package marketdata

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// flightTimeout ends a shared request that hangs. It leaves room for several
// minutes of waiting for credits.
const flightTimeout = 10 * time.Minute

// flights lets concurrent requests for the same data share one API call.
type flights struct {
	ctx   context.Context // ends on shutdown
	mu    sync.Mutex
	calls map[string]*flight
}

type flight struct {
	done     chan struct{}
	priority *Priority
	err      error
}

// do runs fetch, or joins the run already under way for key. The run has its
// own context, so a caller that gives up does not fail the others.
func (f *flights) do(ctx context.Context, key string, p *Priority, fetch func(context.Context, *Priority) error) error {
	f.mu.Lock()
	call, ok := f.calls[key]
	if !ok {
		call = &flight{done: make(chan struct{}), priority: Background()}
		f.calls[key] = call
		go f.run(key, call, fetch)
	}
	f.mu.Unlock()

	raised := p.raised
	for {
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-raised:
			call.priority.Raise()
			raised = nil
		}
	}
}

func (f *flights) run(key string, call *flight, fetch func(context.Context, *Priority) error) {
	ctx, cancel := context.WithTimeout(f.ctx, flightTimeout)
	defer cancel()
	defer func() {
		if cause := recover(); cause != nil {
			call.err = fmt.Errorf("panic while fetching %s: %v", key, cause)
		}
		f.mu.Lock()
		delete(f.calls, key)
		f.mu.Unlock()
		close(call.done)
	}()
	call.err = fetch(ctx, call.priority)
}
