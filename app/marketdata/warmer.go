package marketdata

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"alertengine/app/engine"
)

const (
	warmerTick    = 5 * time.Second
	warmerCalls   = 8
	retryFailed   = 15 * time.Second
	retryLate     = 3 * time.Second
	latestCandles = 2 // a newest candle this many intervals old is probably just late
)

// Warmer fetches the history that the engine's indicators wait for. It is the
// only REST traffic that stream rules cause, and ticks never trigger it.
type Warmer struct {
	Engine *engine.Engine
	Data   *Service

	mu      sync.Mutex
	pending map[engine.Warmup]*attempt
}

type attempt struct {
	running bool
	late    bool // the newest candle was missing once already
	next    time.Time
}

// Run serves warm-ups until ctx ends.
func (w *Warmer) Run(ctx context.Context) {
	w.pending = map[engine.Warmup]*attempt{}
	slots := make(chan struct{}, warmerCalls)
	var wg sync.WaitGroup
	defer wg.Wait()
	ticker := time.NewTicker(warmerTick)
	defer ticker.Stop()
	for {
		for _, job := range w.due() {
			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return
			}
			wg.Go(func() {
				defer func() { <-slots }()
				w.warm(ctx, job)
			})
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-w.Engine.Cold():
		}
	}
}

// due returns the warm-ups to start now and marks them as running.
func (w *Warmer) due() []engine.Warmup {
	wanted := w.Engine.Warmups()
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []engine.Warmup
	for _, job := range wanted {
		a, ok := w.pending[job]
		if !ok {
			a = &attempt{}
			w.pending[job] = a
		}
		if !a.running && time.Now().After(a.next) {
			a.running = true
			out = append(out, job)
		}
	}
	return out
}

func (w *Warmer) warm(ctx context.Context, job engine.Warmup) {
	candles, sentAt, err := w.Data.History(ctx, job.Symbol, job.Interval, job.Candles)
	w.mu.Lock()
	a := w.pending[job]
	a.running = false
	switch {
	case err != nil && !NoData(err):
		a.next = time.Now().Add(retryFailed)
		w.mu.Unlock()
		if ctx.Err() == nil {
			slog.Warn("warm-up failed", "symbol", job.Symbol, "interval", job.Interval, "err", err)
		}
		return
	case !a.late && isLate(candles, sentAt, job.Interval):
		a.late, a.next = true, time.Now().Add(retryLate)
		w.mu.Unlock()
		return
	}
	delete(w.pending, job)
	w.mu.Unlock()
	w.Engine.Warm(job, candles, sentAt)
	slog.Info("indicators ready", "symbol", job.Symbol, "interval", job.Interval, "candles", len(candles))
}

// isLate reports whether the last closed candle is missing although the one
// before it is there. Older gaps are real: quiet markets have no candles.
func isLate(candles []engine.Candle, at time.Time, interval string) bool {
	if len(candles) == 0 {
		return false
	}
	length := engine.Length(interval)
	current := at.UnixNano() - at.UnixNano()%length
	return candles[len(candles)-1].Start == current-latestCandles*length
}
