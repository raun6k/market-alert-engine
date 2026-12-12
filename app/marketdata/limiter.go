package marketdata

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

const (
	// headroom stays unused, in case the provider counts a call differently.
	headroom = 10
	// reserve is the share of each minute that background work leaves to
	// requests a user is waiting for.
	reserve = 90
	// clockSkew is how long after the start of a minute waiting calls resume,
	// so that the provider has certainly restored the credits.
	clockSkew = 500 * time.Millisecond
)

// Priority is the urgency of a request. It can be raised while the request
// waits, when a user starts waiting for background work.
type Priority struct {
	once   sync.Once
	raised chan struct{}
}

// Background returns the priority of work nobody is waiting for.
func Background() *Priority { return &Priority{raised: make(chan struct{})} }

// User returns the priority of work a user is waiting for.
func User() *Priority {
	p := Background()
	p.Raise()
	return p
}

// Raise gives the request user priority.
func (p *Priority) Raise() { p.once.Do(func() { close(p.raised) }) }

func (p *Priority) isUser() bool {
	select {
	case <-p.raised:
		return true
	default:
		return false
	}
}

// Limiter keeps the whole engine within its API credits, which the provider
// restores at the start of every clock minute.
type Limiter struct {
	mu     sync.Mutex
	limit  int
	minute int64
	used   int
}

// NewLimiter returns a limiter for a plan with the given credits per minute.
func NewLimiter(perMinute int) *Limiter { return &Limiter{limit: perMinute - headroom} }

// Acquire reserves credits, waiting for the next minute when the current one
// has none left for this priority.
func (l *Limiter) Acquire(ctx context.Context, cost int, p *Priority) error {
	for {
		wait, err := l.take(cost, p.isUser())
		if err != nil || wait == 0 {
			return err
		}
		raised := p.raised
		if p.isUser() {
			raised = nil // already raised: wait only for the clock
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return context.Cause(ctx)
		case <-raised:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// take reserves credits or returns how long to wait before trying again.
func (l *Limiter) take(cost int, user bool) (time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	budget := l.limit
	if !user {
		budget -= reserve
	}
	if cost > budget {
		return 0, fmt.Errorf("a call costs %d credits but the budget is %d per minute", cost, budget)
	}
	now := l.roll()
	if l.used+cost <= budget {
		l.used += cost
		return 0, nil
	}
	next := time.Unix((l.minute+1)*60, 0).Add(clockSkew)
	return next.Sub(now), nil
}

// roll starts a new budget when the minute has changed.
func (l *Limiter) roll() time.Time {
	now := time.Now()
	if minute := now.Unix() / 60; minute != l.minute {
		if l.used > 0 {
			slog.Debug("api credits", "used", l.used, "limit", l.limit)
		}
		l.minute, l.used = minute, 0
	}
	return now
}

// Observe raises the count to what the provider reports, for example for
// credits spent before a restart.
func (l *Limiter) Observe(used int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll()
	l.used = max(l.used, used)
}

// Exhaust records that the provider refused a call, so everyone waits for the
// next minute.
func (l *Limiter) Exhaust() { l.Observe(l.limit) }

// Plentiful reports whether optional calls are affordable in this minute.
func (l *Limiter) Plentiful() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.roll()
	return l.used < l.limit/2
}
