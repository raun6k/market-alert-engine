// Package engine checks stream rules against ticks. Live ticks and eval ticks
// take the same path through candles, indicators, rules and alerts.
package engine

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"alertengine/app/alert"
	"alertengine/app/indicator"
	"alertengine/app/rule"
	"alertengine/platform/fault"
	"alertengine/platform/sqlite"
	"alertengine/platform/timefmt"
)

const (
	flushInterval = time.Second
	// maxAhead is how far a live tick may lie in the future. Accepting a wrong
	// timestamp would make every later tick look out of order.
	maxAhead = 5 * time.Second
)

// Tick is one price of one symbol.
type Tick struct {
	Symbol string
	Price  float64
	At     int64
}

// Engine evaluates stream rules.
type Engine struct {
	registry registry
	repo     repository
	seq      atomic.Int64
	now      func() time.Time
	// changed and cold are signals with room for one; sending never blocks.
	changed chan struct{}
	cold    chan struct{}
}

// New restores the engine from the database. No tick may be processed before
// it returns.
func New(ctx context.Context, db *sqlite.DB, alerts *alert.Repository, rules *rule.Repository) (*Engine, error) {
	e := &Engine{
		registry: registry{symbols: map[string]*symbol{}},
		repo:     repository{db: db, alerts: alerts},
		now:      time.Now,
		changed:  make(chan struct{}, 1),
		cold:     make(chan struct{}, 1),
	}
	states, err := e.repo.load(ctx)
	if err != nil {
		return nil, err
	}
	stored, err := rules.OfKind(ctx, rule.Stream)
	if err != nil {
		return nil, err
	}
	progress, err := rules.Progress(ctx, rule.Stream)
	if err != nil {
		return nil, err
	}
	watched := map[string]bool{}
	for _, r := range stored {
		for _, name := range r.Symbols {
			watched[name] = true
		}
	}
	var orphans []string
	for name, st := range states {
		e.seq.Store(max(e.seq.Load(), st.seq))
		if !watched[name] && !rule.IsEval(name) {
			orphans = append(orphans, name)
			continue
		}
		found, _ := e.registry.find([]string{name}, true)
		found[0].state, found[0].savedSeq = st, st.seq
		found[0].lastUsed.Store(st.lastAt)
	}
	for _, r := range stored {
		for _, name := range r.Symbols {
			found, _ := e.registry.find([]string{name}, true)
			found[0].attach(r, progress[r.ID][name].Firing)
		}
	}
	return e, e.repo.forget(orphans)
}

// Activate implements rule.Activator.
func (e *Engine) Activate(r *rule.Rule, save func() error) error {
	symbols, evicted := e.registry.lock(slices.Sorted(slices.Values(r.Symbols)), true)
	defer unlock(symbols)
	defer e.dropUnwatched(symbols)
	if err := e.repo.forget(evicted); err != nil {
		return err
	}
	if err := save(); err != nil {
		return err
	}
	for _, s := range symbols {
		s.attach(r, false)
	}
	signal(e.changed)
	signal(e.cold)
	return nil
}

// Deactivate implements rule.Activator.
func (e *Engine) Deactivate(r *rule.Rule, remove func() error) error {
	symbols, _ := e.registry.lock(slices.Sorted(slices.Values(r.Symbols)), false)
	defer unlock(symbols)
	if err := remove(); err != nil {
		return err
	}
	for _, s := range symbols {
		s.detach(r.ID)
	}
	e.dropUnwatched(symbols)
	signal(e.changed)
	return nil
}

// dropUnwatched forgets live symbols without rules. Keeping their last price
// would show a false crossing to a rule created hours later.
func (e *Engine) dropUnwatched(symbols []*symbol) {
	var dropped []string
	for _, s := range symbols {
		if !s.eval && len(s.bindings) == 0 && !s.dead {
			e.registry.drop(s)
			dropped = append(dropped, s.name)
		}
	}
	if err := e.repo.forget(dropped); err != nil {
		slog.Error("forget unwatched symbols", "err", err)
	}
}

// Process applies eval ticks: all of them or, if any is invalid, none. Alerts
// are saved when it returns.
func (e *Engine) Process(ticks []Tick) error { return e.process(ticks, false) }

// ProcessLive applies ticks from the stream. It drops invalid ones, and a tick
// that cannot be processed does not stop the others.
func (e *Engine) ProcessLive(ticks []Tick) {
	err := e.processSafely(ticks)
	if err == nil {
		return
	}
	if len(ticks) == 1 {
		slog.Error("tick not processed", "symbol", ticks[0].Symbol, "err", err)
		return
	}
	for _, t := range ticks {
		e.ProcessLive([]Tick{t})
	}
}

func (e *Engine) processSafely(ticks []Tick) (err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("panic: %v", cause)
		}
	}()
	return e.process(ticks, true)
}

// staged is the next state of a symbol, which becomes current only after it is
// saved.
type staged struct {
	symbol *symbol
	next   state
	firing map[*binding]bool
}

func (e *Engine) process(ticks []Tick, live bool) error {
	names := make([]string, len(ticks))
	for i, t := range ticks {
		names[i] = t.Symbol
	}
	slices.Sort(names)
	symbols, evicted := e.registry.lock(slices.Compact(names), !live)
	defer unlock(symbols)
	if err := e.repo.forget(evicted); err != nil {
		return err
	}

	stage := make(map[string]*staged, len(symbols))
	for _, s := range symbols {
		stage[s.name] = &staged{symbol: s, next: s.state}
	}
	var out changes
	for i, t := range ticks {
		st, ok := stage[t.Symbol]
		if !ok {
			continue // the last rule was deleted while the tick was on its way
		}
		if err := e.check(i, t, &st.next, live); err != nil {
			if !live {
				return err
			}
			slog.Debug("live tick dropped", "reason", err)
			continue
		}
		st.apply(t, &out)
	}

	now := e.now().UnixNano()
	for _, s := range symbols {
		st := stage[s.name]
		st.next.seq = e.seq.Add(1)
		s.lastUsed.Store(now)
		if !live || len(out.alerts)+len(out.firing) > 0 {
			out.symbols = append(out.symbols, st.snapshot())
		}
	}
	if len(out.symbols) > 0 {
		if err := e.repo.save(out); err != nil {
			return err
		}
	}
	for _, s := range symbols {
		st := stage[s.name]
		s.state = st.next
		if len(out.symbols) > 0 {
			s.savedSeq = st.next.seq
		}
		for b, firing := range st.firing {
			b.firing = firing
		}
	}
	return nil
}

func (e *Engine) check(i int, t Tick, s *state, live bool) error {
	if s.seen && t.At < s.lastAt {
		return fault.Invalidf("ticks[%d]: %s timestamp %s is before the previous tick at %s; send the ticks of a symbol in time order",
			i, t.Symbol, timefmt.Format(t.At), timefmt.Format(s.lastAt))
	}
	if live && t.At > e.now().Add(maxAhead).UnixNano() {
		return fault.Invalidf("%s timestamp %s is in the future", t.Symbol, timefmt.Format(t.At))
	}
	return nil
}

// apply advances the symbol by one tick and checks its rules.
func (st *staged) apply(t Tick, out *changes) {
	before := st.next
	st.next.advance(t, st.symbol.history())
	for _, b := range st.symbol.bindings {
		firing, changed := st.firing[b]
		if !changed {
			firing = b.firing
		}
		result := b.rule.Condition.Eval(&st.next, &before)
		if result == rule.Unknown || (result == rule.True) == firing {
			continue
		}
		if st.firing == nil {
			st.firing = map[*binding]bool{}
		}
		st.firing[b] = result == rule.True
		out.firing = append(out.firing, firingChange{b.rule.ID, t.Symbol, result == rule.True, t.At})
		if result == rule.True {
			out.alerts = append(out.alerts, alert.Alert{
				UserID: b.rule.UserID, RuleID: b.rule.ID, Symbol: t.Symbol,
				TriggeredAt: t.At, Values: rule.Values(b.rule.Condition, &st.next),
			})
		}
	}
}

// snapshot returns what has to be saved to continue from the staged state.
func (st *staged) snapshot() snapshot {
	snap := st.next.snapshot(st.symbol.name)
	if !st.symbol.eval {
		return snap
	}
	snap.closed, snap.oldest = map[string][]Candle{}, map[string]int64{}
	for i, interval := range indicator.StreamIntervals {
		closed := st.next.series[i].closed
		// Candles that closed in this batch start at or after the one that
		// was open before it.
		from := len(closed)
		if previous := st.symbol.state.series[i]; previous.hasOpen {
			for from > 0 && closed[from-1].Start >= previous.open.Start {
				from--
			}
		} else {
			from = 0
		}
		if from < len(closed) {
			snap.closed[interval], snap.oldest[interval] = closed[from:], closed[0].Start
		}
	}
	return snap
}

func (s *state) snapshot(name string) snapshot {
	snap := snapshot{symbol: name, seq: s.seq, lastAt: s.lastAt, price: s.price, open: map[string]Candle{}}
	for i, interval := range indicator.StreamIntervals {
		if s.series[i].hasOpen {
			snap.open[interval] = s.series[i].open
		}
	}
	return snap
}

// Run saves the last prices of live symbols about once a second, so a crossing
// that spans a restart is still seen. It saves once more before returning.
func (e *Engine) Run(ctx context.Context) {
	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			e.flush()
			return
		case <-ticker.C:
			e.flush()
		}
	}
}

// flush copies the states first and opens its transaction after releasing the
// locks, so ticks never wait for it.
func (e *Engine) flush() {
	live := e.registry.live()
	var out changes
	var flushed []*symbol
	for _, s := range live {
		s.mu.Lock()
		if s.state.seen && !s.dead && s.state.seq > s.savedSeq {
			out.symbols = append(out.symbols, s.state.snapshot(s.name))
			flushed = append(flushed, s)
		}
		s.mu.Unlock()
	}
	if len(out.symbols) == 0 {
		return
	}
	if err := e.repo.save(out); err != nil {
		slog.Error("save live prices", "err", err)
		return
	}
	for i, s := range flushed {
		s.mu.Lock()
		s.savedSeq = max(s.savedSeq, out.symbols[i].seq)
		s.mu.Unlock()
	}
}

// Wanted returns the live symbols that have rules.
func (e *Engine) Wanted() []string {
	live := e.registry.live()
	names := make([]string, len(live))
	for i, s := range live {
		names[i] = s.name
	}
	return names
}

// Changed signals that Wanted may return something new.
func (e *Engine) Changed() <-chan struct{} { return e.changed }

func signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}
