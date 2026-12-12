package engine

import (
	"cmp"
	"slices"
	"time"

	"alertengine/app/indicator"
	"alertengine/app/rule"
)

const (
	// evalHistory is how many closed candles an EVAL: symbol keeps per
	// interval. Such symbols have no other source of history for a rule that
	// is created later.
	evalHistory = 5000
	// liveHistory only has to bridge the time a warm-up request takes.
	liveHistory = 20
)

// lengths are the candle lengths of indicator.StreamIntervals, in the same
// order.
var lengths = func() [3]int64 {
	var out [3]int64
	for i, name := range indicator.StreamIntervals {
		d, err := time.ParseDuration(map[string]string{"1min": "1m", "5min": "5m", "1h": "1h"}[name])
		if err != nil {
			panic("stream interval without a length: " + name)
		}
		out[i] = int64(d)
	}
	return out
}()

// Candle is a candle reduced to what price indicators need.
type Candle struct {
	Start int64   `json:"start"`
	Close float64 `json:"close"`
}

// line is an indicator calculation shared by all rules on a symbol.
type line struct {
	calc indicator.Calculator
	// ready is false while a live symbol waits for its history.
	ready bool
}

// series holds the candles and calculations of one interval.
type series struct {
	open    Candle
	hasOpen bool
	closed  []Candle
	lines   map[string]line
}

// state is the market data of one symbol as of its last tick. Copies are
// independent: closing a candle replaces the lines instead of changing them,
// and appends only past the end of older copies.
type state struct {
	seq    int64 // increases with every change, across all symbols
	lastAt int64
	price  float64
	seen   bool
	series [3]series
}

// floor returns the start of the candle that contains at.
func floor(at, length int64) int64 {
	offset := at % length
	if offset < 0 {
		offset += length
	}
	return at - offset
}

// advance applies a tick. The first tick of a new interval closes the previous
// candle before rules see the tick.
func (s *state) advance(t Tick, history int) {
	for i := range s.series {
		sr := &s.series[i]
		start := floor(t.At, lengths[i])
		if sr.hasOpen && start > sr.open.Start {
			sr.close(history)
		}
		sr.open, sr.hasOpen = Candle{start, t.Price}, true
	}
	s.price, s.lastAt, s.seen = t.Price, t.At, true
}

func (sr *series) close(history int) {
	sr.closed = append(sr.closed, sr.open)
	if len(sr.closed) >= 2*history {
		sr.closed = slices.Clone(sr.closed[len(sr.closed)-history:])
	}
	if len(sr.lines) == 0 {
		return
	}
	lines := make(map[string]line, len(sr.lines))
	for key, l := range sr.lines {
		l.calc = l.calc.Clone()
		l.calc.Push(sr.open.Close)
		lines[key] = l
	}
	sr.lines = lines
}

// replay returns a calculation over candles that have already closed.
func replay(spec *indicator.Spec, candles []Candle) line {
	calc := spec.NewCalculator()
	for _, c := range candles {
		calc.Push(c.Close)
	}
	return line{calc: calc, ready: true}
}

// merge puts fetched history under the candles built from ticks. fetchedAt
// tells which of the fetched candles had closed. Fetched candles win, because
// the engine may have missed ticks while it was disconnected.
func (sr *series) merge(fetched []Candle, fetchedAt, length int64) []Candle {
	cut, _ := slices.BinarySearchFunc(fetched, floor(fetchedAt, length), func(c Candle, at int64) int {
		return cmp.Compare(c.Start, at)
	})
	closed, open := slices.Clone(fetched[:cut]), fetched[cut:]
	last := func() int64 {
		if len(closed) == 0 {
			return -1 << 63
		}
		return closed[len(closed)-1].Start
	}
	for _, c := range sr.closed {
		if c.Start > last() {
			closed = append(closed, c)
		}
	}
	if sr.hasOpen && sr.open.Start <= last() {
		sr.hasOpen = false
	}
	if len(open) > 0 && open[0].Start > last() && (!sr.hasOpen || sr.open.Start < open[0].Start) {
		if sr.hasOpen {
			closed = append(closed, sr.open)
		}
		sr.open, sr.hasOpen = open[0], true
	}
	sr.closed = slices.Clone(closed[max(0, len(closed)-liveHistory):])
	return closed
}

// Price implements rule.Source.
func (s *state) Price() rule.Value {
	if !s.seen {
		return rule.Value{}
	}
	return rule.Of(s.price)
}

// Indicator implements rule.Source.
func (s *state) Indicator(spec *indicator.Spec) rule.Value {
	l, ok := s.series[intervalIndex(spec)].lines[spec.Series()]
	if !ok || !l.ready {
		return rule.Value{Status: rule.NotReady}
	}
	if v, ok := l.calc.Value(spec.Output); ok {
		return rule.Of(v)
	}
	return rule.Value{}
}

// Field implements rule.Source. Stream rules have no fundamentals.
func (s *state) Field(rule.Field) rule.Value { return rule.Value{} }

func intervalIndex(spec *indicator.Spec) int {
	return slices.Index(indicator.StreamIntervals, spec.Interval)
}

// Length returns the length of a stream interval in nanoseconds.
func Length(interval string) int64 {
	return lengths[slices.Index(indicator.StreamIntervals, interval)]
}
