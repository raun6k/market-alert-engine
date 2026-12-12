package engine

import (
	"slices"
	"strings"
	"sync"

	"alertengine/app/rule"
)

// maxEvalSymbols bounds memory, because anyone can post eval ticks.
const maxEvalSymbols = 5000

// registry finds symbols by name.
//
// Lock order: the registry's lock is never held while waiting for a symbol, so
// it may be taken with or without symbol locks held. Several symbols are locked
// in name order, and always before the database.
type registry struct {
	mu        sync.RWMutex
	symbols   map[string]*symbol
	evalCount int
}

// lock returns the named symbols, locked. Names must be sorted and unique.
// With create it adds missing ones; otherwise it leaves them out. The caller
// must defer unlock. Evicted lists EVAL: symbols that made room for new ones.
func (r *registry) lock(names []string, create bool) (locked []*symbol, evicted []string) {
	for {
		found, removed := r.find(names, create)
		evicted = append(evicted, removed...)
		stale := false
		for _, s := range found {
			s.mu.Lock()
			stale = stale || s.dead
		}
		if !stale {
			return found, evicted
		}
		unlock(found)
	}
}

func unlock(symbols []*symbol) {
	for _, s := range symbols {
		s.mu.Unlock()
	}
}

func (r *registry) find(names []string, create bool) (found []*symbol, evicted []string) {
	r.mu.RLock()
	for _, name := range names {
		if s, ok := r.symbols[name]; ok {
			found = append(found, s)
		}
	}
	r.mu.RUnlock()
	if !create || len(found) == len(names) {
		return found, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	found = found[:0]
	for _, name := range names {
		s, ok := r.symbols[name]
		if !ok {
			s = &symbol{name: name, eval: rule.IsEval(name)}
			if s.eval {
				if r.evalCount >= maxEvalSymbols {
					evicted = append(evicted, r.evict(names)...)
				}
				r.evalCount++
			}
			r.symbols[name] = s
		}
		found = append(found, s)
	}
	return found, evicted
}

// evict drops the EVAL: symbol without rules that was used least recently. It
// skips symbols that are in use rather than wait for them.
func (r *registry) evict(keep []string) []string {
	var oldest *symbol
	for _, s := range r.symbols {
		if s.eval && s.ruleCount.Load() == 0 && (oldest == nil || s.lastUsed.Load() < oldest.lastUsed.Load()) &&
			!slices.Contains(keep, s.name) {
			oldest = s
		}
	}
	if oldest == nil || !oldest.mu.TryLock() {
		return nil
	}
	defer oldest.mu.Unlock()
	if len(oldest.bindings) > 0 {
		return nil
	}
	oldest.dead = true
	delete(r.symbols, oldest.name)
	r.evalCount--
	return []string{oldest.name}
}

// drop removes a live symbol that no rule watches any more. The caller holds
// its lock.
func (r *registry) drop(s *symbol) {
	s.dead = true
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.symbols, s.name)
}

// live returns the symbols that need the WebSocket stream, sorted by name.
func (r *registry) live() []*symbol {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []*symbol
	for _, s := range r.symbols {
		if !s.eval {
			out = append(out, s)
		}
	}
	slices.SortFunc(out, func(a, b *symbol) int { return strings.Compare(a.name, b.name) })
	return out
}
