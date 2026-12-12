package engine

import (
	"time"

	"alertengine/app/indicator"
)

// Warmup asks for the history of one live symbol and interval.
type Warmup struct {
	Symbol   string
	Interval string
	Candles  int
}

// Cold signals that Warmups may return something new.
func (e *Engine) Cold() <-chan struct{} { return e.cold }

// Warmups lists the history that rules are waiting for. Their indicators are
// not ready until Warm is called.
func (e *Engine) Warmups() []Warmup {
	var out []Warmup
	for _, s := range e.registry.live() {
		s.mu.Lock()
		var need [len(lengths)]int
		for _, b := range s.bindings {
			for _, spec := range b.rule.Indicators() {
				i := intervalIndex(spec)
				if !s.state.series[i].lines[spec.Series()].ready {
					need[i] = max(need[i], spec.Warmup())
				}
			}
		}
		// All calculations of an interval are rebuilt together, so fetch
		// enough for the longest.
		for i, interval := range indicator.StreamIntervals {
			if need[i] == 0 {
				continue
			}
			for _, b := range s.bindings {
				for _, spec := range b.rule.Indicators() {
					if spec.Interval == interval {
						need[i] = max(need[i], spec.Warmup())
					}
				}
			}
			out = append(out, Warmup{s.name, interval, need[i]})
		}
		s.mu.Unlock()
	}
	return out
}

// Warm gives a live symbol its history, oldest first. The last candle may
// still have been open at fetchedAt.
func (e *Engine) Warm(w Warmup, candles []Candle, fetchedAt time.Time) {
	symbols, _ := e.registry.lock([]string{w.Symbol}, false)
	defer unlock(symbols)
	for _, s := range symbols {
		for i, interval := range indicator.StreamIntervals {
			if interval != w.Interval {
				continue
			}
			sr := &s.state.series[i]
			history := sr.merge(candles, fetchedAt.UnixNano(), lengths[i])
			lines := make(map[string]line, len(sr.lines))
			for _, b := range s.bindings {
				for _, spec := range b.rule.Indicators() {
					if _, done := lines[spec.Series()]; !done && spec.Interval == interval {
						lines[spec.Series()] = replay(spec, history)
					}
				}
			}
			sr.lines = lines
		}
	}
}

// Reconnected tells the engine that it saw no ticks between down and up. If a
// candle closed in that time, its close is unknown, so the history is fetched
// again before the indicators are used.
func (e *Engine) Reconnected(down, up time.Time) {
	for _, s := range e.registry.live() {
		s.mu.Lock()
		for i := range s.state.series {
			if floor(down.UnixNano(), lengths[i]) == floor(up.UnixNano(), lengths[i]) {
				continue
			}
			for key, l := range s.state.series[i].lines {
				l.ready = false
				s.state.series[i].lines[key] = l
			}
		}
		s.mu.Unlock()
	}
	signal(e.cold)
}
