package engine

import (
	"slices"
	"sync"
	"sync/atomic"

	"alertengine/app/rule"
)

// binding is a rule on one symbol. Its fields belong to the symbol's mutex.
type binding struct {
	rule   *rule.Rule
	firing bool
}

// symbol owns everything that a tick for it can touch, so ticks for different
// symbols do not wait for each other.
type symbol struct {
	name string
	eval bool

	// Read without mu to pick an EVAL: symbol to evict.
	ruleCount atomic.Int32
	lastUsed  atomic.Int64

	mu       sync.Mutex
	dead     bool // removed from the registry; look it up again
	bindings []*binding
	state    state
	savedSeq int64
}

func (s *symbol) history() int {
	if s.eval {
		return evalHistory
	}
	return liveHistory
}

// attach adds a rule and the calculations it needs. EVAL: symbols compute them
// from their own candles; live ones wait for a warm-up.
func (s *symbol) attach(r *rule.Rule, firing bool) {
	s.bindings = append(s.bindings, &binding{rule: r, firing: firing})
	s.ruleCount.Store(int32(len(s.bindings)))
	for _, spec := range r.Indicators() {
		sr := &s.state.series[intervalIndex(spec)]
		if _, ok := sr.lines[spec.Series()]; ok {
			continue
		}
		if sr.lines == nil {
			sr.lines = map[string]line{}
		}
		l := line{calc: spec.NewCalculator()}
		if s.eval {
			l = replay(spec, sr.closed)
		}
		sr.lines[spec.Series()] = l
	}
}

// detach removes a rule and the calculations no other rule needs.
func (s *symbol) detach(ruleID string) {
	s.bindings = slices.DeleteFunc(s.bindings, func(b *binding) bool { return b.rule.ID == ruleID })
	s.ruleCount.Store(int32(len(s.bindings)))
	used := map[string]bool{}
	for _, b := range s.bindings {
		for _, spec := range b.rule.Indicators() {
			used[spec.Series()] = true
		}
	}
	for i := range s.state.series {
		for key := range s.state.series[i].lines {
			if !used[key] {
				delete(s.state.series[i].lines, key)
			}
		}
	}
}
