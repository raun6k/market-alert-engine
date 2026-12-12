package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"alertengine/app/alert"
	"alertengine/app/indicator"
	"alertengine/app/rule"
	"alertengine/platform/sqlite"
	"alertengine/platform/timefmt"
)

const user = "trader"

// harness runs an engine on a database file and can restart it.
type harness struct {
	t      *testing.T
	path   string
	db     *sqlite.DB
	rules  *rule.Repository
	alerts *alert.Repository
	engine *Engine
	nextID int
}

func newHarness(t *testing.T) *harness {
	h := &harness{t: t, path: filepath.Join(t.TempDir(), "test.db")}
	h.start()
	t.Cleanup(func() { _ = h.db.Close() })
	return h
}

func (h *harness) start() {
	h.t.Helper()
	var err error
	if h.db, err = sqlite.Open(h.path); err != nil {
		h.t.Fatal(err)
	}
	h.rules = &rule.Repository{DB: h.db, Parser: &rule.Parser{Indicators: indicator.NewCatalogue()}}
	if h.alerts, err = alert.NewRepository(h.db); err != nil {
		h.t.Fatal(err)
	}
	if h.engine, err = New(h.t.Context(), h.db, h.alerts, h.rules); err != nil {
		h.t.Fatal(err)
	}
}

// restart drops everything that was not committed, as kill -9 does.
func (h *harness) restart() {
	h.t.Helper()
	if err := h.db.Close(); err != nil {
		h.t.Fatal(err)
	}
	h.start()
}

func (h *harness) add(symbol, condition string) *rule.Rule {
	h.t.Helper()
	r, err := h.rules.Parser.Parse(fmt.Appendf(nil, `{"name": "n", "symbols": [%q], "condition": %s}`, symbol, condition))
	if err != nil {
		h.t.Fatal(err)
	}
	h.nextID++
	r.ID, r.UserID, r.CreatedAt = fmt.Sprintf("rule-%03d", h.nextID), user, int64(h.nextID)
	if err := h.engine.Activate(r, func() error { return h.rules.Insert(r) }); err != nil {
		h.t.Fatal(err)
	}
	return r
}

func (h *harness) remove(r *rule.Rule) {
	h.t.Helper()
	if err := h.engine.Deactivate(r, func() error { return h.rules.Delete(r.UserID, r.ID) }); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) fired() []string {
	h.t.Helper()
	alerts, err := h.alerts.Since(context.Background(), user, math.MinInt64)
	if err != nil {
		h.t.Fatal(err)
	}
	out := []string{}
	for _, a := range alerts {
		out = append(out, a.RuleID+" "+a.Symbol+" "+timefmt.Format(a.TriggeredAt))
	}
	return out
}

func (h *harness) expect(want ...string) {
	h.t.Helper()
	if got := h.fired(); !slices.Equal(got, want) {
		h.t.Errorf("alerts:\ngot  %v\nwant %v", got, want)
	}
}

// at returns a time of day on an arbitrary date.
func at(clock string) int64 {
	ns, err := timefmt.Parse("2026-12-12T" + clock + "Z")
	if err != nil {
		panic(err)
	}
	return ns
}

func price(op string, value float64) string {
	return fmt.Sprintf(`{"left": {"price": {}}, "op": %q, "right": {"value": %v}}`, op, value)
}

func (h *harness) feed(symbol string, ticks ...Tick) {
	h.t.Helper()
	for i := range ticks {
		ticks[i].Symbol = symbol
	}
	if err := h.engine.Process(ticks); err != nil {
		h.t.Fatal(err)
	}
}

func TestFiresOncePerCrossing(t *testing.T) {
	h := newHarness(t)
	h.add("EVAL:A", price("crosses_above", 100))
	h.add("EVAL:A", price("gt", 100))
	h.feed("EVAL:A",
		Tick{Price: 101, At: at("15:00:00")}, // no previous tick: not a crossing
		Tick{Price: 102, At: at("15:00:01")},
		Tick{Price: 100, At: at("15:00:02")},
		Tick{Price: 101, At: at("15:00:03")},
		Tick{Price: 103, At: at("15:00:04")},
	)
	h.expect(
		"rule-002 EVAL:A 2026-12-12T15:00:00.000Z",
		"rule-001 EVAL:A 2026-12-12T15:00:03.000Z",
		"rule-002 EVAL:A 2026-12-12T15:00:03.000Z",
	)
}

func TestRejectedBatchLeavesNoTrace(t *testing.T) {
	h := newHarness(t)
	h.add("EVAL:A", price("gt", 100))
	h.add("EVAL:B", price("gt", 100))
	h.feed("EVAL:A", Tick{Price: 99, At: at("15:00:05")})
	err := h.engine.Process([]Tick{
		{"EVAL:B", 101, at("15:00:00")},
		{"EVAL:A", 101, at("15:00:06")},
		{"EVAL:A", 102, at("15:00:04")},
	})
	if want := "ticks[2]: EVAL:A timestamp 2026-12-12T15:00:04.000Z is before the previous tick"; err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("got %v, want %s", err, want)
	}
	h.expect()
	h.restart()
	h.expect()
	// Equal timestamps are valid, also against the last saved tick.
	h.feed("EVAL:A", Tick{Price: 101, At: at("15:00:05")}, Tick{Price: 99, At: at("15:00:05")})
	h.expect("rule-001 EVAL:A 2026-12-12T15:00:05.000Z")
}

func TestRestartKeepsFiringAndPreviousPrice(t *testing.T) {
	h := newHarness(t)
	h.add("EVAL:A", price("gt", 100))
	h.add("EVAL:A", price("crosses_above", 105))
	h.feed("EVAL:A", Tick{Price: 101, At: at("15:00:00")})
	h.restart()
	h.feed("EVAL:A", Tick{Price: 106, At: at("15:00:01")})
	h.expect("rule-001 EVAL:A 2026-12-12T15:00:00.000Z", "rule-002 EVAL:A 2026-12-12T15:00:01.000Z")
}

func TestDeletedRuleCannotFire(t *testing.T) {
	h := newHarness(t)
	r := h.add("EVAL:A", price("gt", 100))
	h.remove(r)
	h.feed("EVAL:A", Tick{Price: 101, At: at("15:00:00")})
	h.expect()
	if err := h.engine.Deactivate(r, func() error { return h.rules.Delete(r.UserID, r.ID) }); err == nil {
		t.Error("deleting twice succeeded")
	}
}

func TestFailedSaveChangesNothing(t *testing.T) {
	h := newHarness(t)
	h.add("EVAL:A", price("gt", 100))
	broken := errors.New("disk full")
	r := &rule.Rule{ID: "x", UserID: user, Symbols: []string{"EVAL:A"}}
	if err := h.engine.Activate(r, func() error { return broken }); !errors.Is(err, broken) {
		t.Fatalf("got %v", err)
	}
	h.feed("EVAL:A", Tick{Price: 101, At: at("15:00:00")})
	h.expect("rule-001 EVAL:A 2026-12-12T15:00:00.000Z")
}

// TestMatchesReference feeds random ticks in random batches, restarts the
// engine in between, and compares every alert with a slow, simple
// implementation that recomputes everything from the raw ticks.
func TestMatchesReference(t *testing.T) {
	for seed := range uint64(6) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewPCG(seed, 1))
			h := newHarness(t)
			symbols := []string{"EVAL:A", "EVAL:B"}
			ref := reference{ticks: map[string][]Tick{}, firing: map[string]bool{}}
			addRules := func() {
				for _, symbol := range symbols {
					for _, condition := range referenceRules {
						r := h.add(symbol, condition.json)
						ref.rules = append(ref.rules, refRule{r.ID, symbol, condition.holds})
					}
				}
			}
			now, prices := at("15:00:00"), map[string]float64{"EVAL:A": 100, "EVAL:B": 100}
			for batch := range 120 {
				switch {
				case batch == 5 || batch == 60: // the second time, history already exists
					addRules()
				case rng.IntN(10) == 0:
					h.restart()
				}
				var ticks []Tick
				for range 1 + rng.IntN(8) {
					symbol := symbols[rng.IntN(2)]
					now += int64(rng.IntN(40)) * int64(time.Second)
					prices[symbol] = math.Round((prices[symbol]+rng.NormFloat64())*100) / 100
					ticks = append(ticks, Tick{symbol, prices[symbol], now})
				}
				if err := h.engine.Process(ticks); err != nil {
					t.Fatal(err)
				}
				for _, tick := range ticks {
					ref.process(tick)
				}
			}
			got := h.fired()
			slices.Sort(got)
			slices.Sort(ref.alerts)
			if !slices.Equal(got, ref.alerts) {
				t.Errorf("engine raised %d alerts, reference %d", len(got), len(ref.alerts))
				for _, a := range ref.alerts {
					if !slices.Contains(got, a) {
						t.Errorf("missing %s", a)
					}
				}
				for _, a := range got {
					if !slices.Contains(ref.alerts, a) {
						t.Errorf("extra %s", a)
					}
				}
			}
			if len(got) < 20 {
				t.Errorf("only %d alerts; the test proves little", len(got))
			}
		})
	}
}

type reference struct {
	ticks  map[string][]Tick
	rules  []refRule
	firing map[string]bool
	alerts []string
}

type refRule struct {
	id, symbol string
	holds      func(before, now []Tick) bool
}

func (r *reference) process(t Tick) {
	before := r.ticks[t.Symbol]
	now := append(slices.Clone(before), t)
	r.ticks[t.Symbol] = now
	for _, rr := range r.rules {
		if rr.symbol != t.Symbol {
			continue
		}
		holds := rr.holds(before, now)
		if holds && !r.firing[rr.id] {
			r.alerts = append(r.alerts, rr.id+" "+rr.symbol+" "+timefmt.Format(t.At))
		}
		r.firing[rr.id] = holds
	}
}

func last(ticks []Tick) float64 {
	if len(ticks) == 0 {
		return math.NaN() // every comparison with NaN is false
	}
	return ticks[len(ticks)-1].Price
}

// closes returns the closes of all candles but the last, which is open.
func closes(ticks []Tick, length time.Duration) []float64 {
	var out []float64
	for i := 1; i < len(ticks); i++ {
		if ticks[i].At/int64(length) != ticks[i-1].At/int64(length) {
			out = append(out, ticks[i-1].Price)
		}
	}
	return out
}

func refSMA(c []float64, n int) float64 {
	if len(c) < n {
		return math.NaN()
	}
	sum := 0.0
	for _, v := range c[len(c)-n:] {
		sum += v
	}
	return sum / float64(n)
}

func refRSI(c []float64, n int) float64 {
	if len(c) <= n {
		return math.NaN()
	}
	gain, loss := 0.0, 0.0
	for i := 1; i < len(c); i++ {
		up, down := math.Max(c[i]-c[i-1], 0), math.Max(c[i-1]-c[i], 0)
		if i <= n {
			gain, loss = gain+up/float64(n), loss+down/float64(n)
		} else {
			gain, loss = (gain*float64(n-1)+up)/float64(n), (loss*float64(n-1)+down)/float64(n)
		}
	}
	return 100 - 100/(1+gain/loss)
}

var referenceRules = []struct {
	json  string
	holds func(before, now []Tick) bool
}{
	{price("crosses_above", 100), func(b, n []Tick) bool { return last(b) <= 100 && last(n) > 100 }},
	{price("crosses_below", 101), func(b, n []Tick) bool { return last(b) >= 101 && last(n) < 101 }},
	{price("gte", 102), func(_, n []Tick) bool { return last(n) >= 102 }},
	{
		`{"left": {"price": {}}, "op": "crosses_above", "right": {"indicator": {"name": "sma", "interval": "1min", "time_period": 5}}}`,
		func(b, n []Tick) bool {
			return last(b) <= refSMA(closes(b, time.Minute), 5) && last(n) > refSMA(closes(n, time.Minute), 5)
		},
	},
	{
		`{"any": [{"left": {"indicator": {"name": "rsi", "interval": "1min", "time_period": 7}}, "op": "gt", "right": {"value": 60}},
			{"all": [{"left": {"price": {}}, "op": "lt", "right": {"value": 98}},
				{"left": {"indicator": {"name": "sma", "interval": "5min", "time_period": 3}}, "op": "gt", "right": {"price": {}}}]}]}`,
		func(_, n []Tick) bool {
			return refRSI(closes(n, time.Minute), 7) > 60 || last(n) < 98 && refSMA(closes(n, 5*time.Minute), 3) > last(n)
		},
	},
}

func live(h *harness, clock string, prices ...float64) {
	now := at(clock)
	h.engine.now = func() time.Time { return time.Unix(0, now) }
	ticks := make([]Tick, len(prices))
	for i, p := range prices {
		ticks[i] = Tick{"BTC/USD", p, now}
	}
	h.engine.ProcessLive(ticks)
}

func history(end string, values ...float64) []Candle {
	start := at(end) - int64(len(values)-1)*int64(time.Minute)
	candles := make([]Candle, len(values))
	for i, v := range values {
		candles[i] = Candle{start + int64(i)*int64(time.Minute), v}
	}
	return candles
}

const aboveSMA = `{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1min", "time_period": 2}}}`

func TestWarmupDoesNotRepeatAlerts(t *testing.T) {
	h := newHarness(t)
	h.add("BTC/USD", aboveSMA)
	live(h, "15:02:10", 101)
	h.expect() // not ready yet
	want := []Warmup{{"BTC/USD", "1min", 3}}
	if got := h.engine.Warmups(); !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// The last candle was still open when the history was fetched.
	h.engine.Warm(want[0], history("15:02:00", 100, 100, 999), time.Unix(0, at("15:02:20")))
	live(h, "15:02:30", 102)
	h.expect("rule-001 BTC/USD 2026-12-12T15:02:30.000Z")

	h.restart()
	live(h, "15:02:40", 103) // firing, but the indicator is not ready
	if got := h.engine.Warmups(); !slices.Equal(got, want) {
		t.Fatalf("after restart: got %v, want %v", got, want)
	}
	h.engine.Warm(want[0], history("15:02:00", 100, 100, 103), time.Unix(0, at("15:02:41")))
	live(h, "15:02:50", 104)
	h.expect("rule-001 BTC/USD 2026-12-12T15:02:30.000Z")
	live(h, "15:02:51", 99, 105)
	h.expect("rule-001 BTC/USD 2026-12-12T15:02:30.000Z", "rule-001 BTC/USD 2026-12-12T15:02:51.000Z")
}

func TestReconnectFetchesMissedCandles(t *testing.T) {
	h := newHarness(t)
	h.add("BTC/USD", aboveSMA)
	w := Warmup{"BTC/USD", "1min", 3}
	h.engine.Warm(w, history("15:01:00", 100, 100), time.Unix(0, at("15:02:00")))
	live(h, "15:02:10", 50)

	h.engine.Reconnected(time.Unix(0, at("15:02:20")), time.Unix(0, at("15:02:40")))
	if got := h.engine.Warmups(); len(got) > 0 {
		t.Errorf("no candle closed while disconnected, but %v is wanted", got)
	}
	h.engine.Reconnected(time.Unix(0, at("15:02:50")), time.Unix(0, at("15:04:10")))
	if got := h.engine.Warmups(); !slices.Equal(got, []Warmup{w}) {
		t.Fatalf("got %v, want %v", got, w)
	}
	// The engine saw 50 as the last price of 15:02, the API knows better.
	h.engine.Warm(w, history("15:04:00", 100, 100, 200, 300, 301), time.Unix(0, at("15:04:11")))
	live(h, "15:04:20", 240) // the average is 250, not 175
	h.expect()
	live(h, "15:04:21", 251)
	h.expect("rule-001 BTC/USD 2026-12-12T15:04:21.000Z")
}

func TestLiveTicksDropped(t *testing.T) {
	h := newHarness(t)
	h.add("BTC/USD", price("gt", 100))
	live(h, "15:00:10", 99)
	h.engine.ProcessLive([]Tick{{"BTC/USD", 101, at("15:00:09")}}) // late
	h.engine.ProcessLive([]Tick{{"BTC/USD", 101, at("15:00:16")}}) // in the future
	h.engine.ProcessLive([]Tick{{"ETH/USD", 101, at("15:00:10")}}) // nobody watches it
	h.expect()
	live(h, "15:00:11", 101)
	h.expect("rule-001 BTC/USD 2026-12-12T15:00:11.000Z")
}

func TestFlushKeepsLivePriceAndNeverGoesBack(t *testing.T) {
	h := newHarness(t)
	h.add("BTC/USD", price("crosses_above", 100))
	live(h, "15:00:00", 99)
	h.engine.flush()
	h.restart()
	live(h, "15:00:01", 101)
	h.expect("rule-001 BTC/USD 2026-12-12T15:00:01.000Z")

	// A periodic save that copied the old price before the crossing must not
	// replace the newer one.
	late := changes{symbols: []snapshot{{symbol: "BTC/USD", seq: 1, lastAt: at("15:00:00"), price: 99}}}
	if err := h.engine.repo.save(late); err != nil {
		t.Fatal(err)
	}
	h.restart()
	live(h, "15:00:02", 102)
	h.expect("rule-001 BTC/USD 2026-12-12T15:00:01.000Z")
}

func TestUnwatchedSymbolForgetsItsPrice(t *testing.T) {
	h := newHarness(t)
	r := h.add("BTC/USD", price("gt", 0))
	live(h, "15:00:00", 99)
	h.remove(r)
	if got := h.engine.Wanted(); len(got) != 0 {
		t.Errorf("still wants %v", got)
	}
	h.add("BTC/USD", price("crosses_above", 100))
	if got := h.engine.Wanted(); !slices.Equal(got, []string{"BTC/USD"}) {
		t.Errorf("wants %v", got)
	}
	live(h, "18:00:00", 101)
	h.expect("rule-001 BTC/USD 2026-12-12T15:00:00.000Z")
}

// panicking breaks on a chosen price.
type panicking struct{ rule.Condition }

func (p panicking) Eval(now, before rule.Source) rule.Truth {
	if now.Price().Number == 13 {
		panic("unlucky")
	}
	return p.Condition.Eval(now, before)
}

func TestPanicDoesNotStopTheStream(t *testing.T) {
	h := newHarness(t)
	r := h.add("BTC/USD", price("gt", 100))
	r.Condition = panicking{r.Condition}
	live(h, "15:00:00", 1, 13, 101)
	h.expect("rule-001 BTC/USD 2026-12-12T15:00:00.000Z")
}

// TestConcurrentUse mixes everything that takes locks. It fails by hanging or
// through the race detector.
func TestConcurrentUse(t *testing.T) {
	h := newHarness(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	loop := func(step func(i int)) {
		wg.Go(func() {
			for i := 0; ctx.Err() == nil; i++ {
				step(i)
			}
		})
	}
	symbols := []string{"EVAL:A", "EVAL:B", "BTC/USD", "ETH/USD"}
	for worker := range 4 {
		loop(func(i int) {
			id := fmt.Sprintf("c-%d-%d", worker, i)
			r, err := h.rules.Parser.Parse(fmt.Appendf(nil, `{"name": "n", "symbols": [%q, %q], "condition": %s}`,
				symbols[worker], symbols[(worker+1)%4], aboveSMA))
			if err != nil {
				t.Error(err)
				return
			}
			r.ID, r.UserID = id, user
			if err := h.engine.Activate(r, func() error { return h.rules.Insert(r) }); err != nil {
				t.Error(err)
			}
			if err := h.engine.Deactivate(r, func() error { return h.rules.Delete(user, id) }); err != nil {
				t.Error(err)
			}
		})
	}
	loop(func(i int) {
		now := time.Now().UnixNano()
		if err := h.engine.Process([]Tick{{"EVAL:B", float64(i % 7), now}, {"EVAL:A", float64(i % 5), now}}); err != nil {
			t.Error(err)
		}
	})
	loop(func(i int) {
		now := time.Now().UnixNano()
		h.engine.ProcessLive([]Tick{{"ETH/USD", float64(i % 7), now}, {"BTC/USD", float64(i % 5), now}})
	})
	loop(func(int) { h.engine.flush() })
	loop(func(int) {
		for _, w := range h.engine.Warmups() {
			h.engine.Warm(w, nil, time.Now())
		}
		h.engine.Reconnected(time.Now().Add(-time.Hour), time.Now())
	})
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("deadlock")
	}
}

func TestEvictsOldestUnusedEvalSymbol(t *testing.T) {
	r := registry{symbols: map[string]*symbol{}}
	for i := range maxEvalSymbols {
		found, _ := r.find([]string{fmt.Sprintf("EVAL:%d", i)}, true)
		found[0].lastUsed.Store(int64(i + 1))
	}
	r.symbols["EVAL:0"].bindings = []*binding{{}}
	r.symbols["EVAL:0"].ruleCount.Store(1)
	_, evicted := r.find([]string{"EVAL:new"}, true)
	if !slices.Equal(evicted, []string{"EVAL:1"}) || r.evalCount != maxEvalSymbols {
		t.Errorf("evicted %v, %d symbols left", evicted, r.evalCount)
	}
}
