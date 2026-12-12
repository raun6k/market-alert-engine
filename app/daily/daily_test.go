package daily

import (
	"context"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"alertengine/app/alert"
	"alertengine/app/indicator"
	"alertengine/app/marketdata"
	"alertengine/app/rule"
	"alertengine/platform/sqlite"
	"alertengine/platform/timefmt"
)

// fake serves closes for consecutive days from 1 December.
type fake struct {
	closes []float64
	field  rule.Value
	err    error
}

func (f *fake) Closes(context.Context, string, int, *marketdata.Priority) (marketdata.Series, error) {
	var s marketdata.Series
	for i, v := range f.closes {
		s.Points = append(s.Points, marketdata.Point{Date: fmt.Sprintf("2026-12-%02d", i+1), Value: v})
	}
	return s, f.err
}

func (f *fake) Indicator(ctx context.Context, symbol string, _ *indicator.Spec, n int, p *marketdata.Priority) (marketdata.Series, error) {
	return f.Closes(ctx, symbol, n, p)
}

func (f *fake) Field(context.Context, string, rule.Field, *marketdata.Priority) (rule.Value, error) {
	return f.field, f.err
}

func parse(t *testing.T, condition string) *rule.Rule {
	t.Helper()
	p := &rule.Parser{Indicators: indicator.NewCatalogue(), Endpoints: []string{"earnings"}}
	r, err := p.Parse(fmt.Appendf(nil, `{"name": "n", "symbols": ["AAPL"], "condition": %s}`, condition))
	if err != nil {
		t.Fatal(err)
	}
	return r
}

const above10 = `{"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}, {"left": {"field": "earnings.x"}, "op": "gt", "right": {"value": 0}}]}`

func TestBacktest(t *testing.T) {
	above := `{"left": {"price": {}}, "op": "gt", "right": {"value": 10}}`
	tests := []struct {
		name, condition string
		closes          []float64
		days            int
		want            []string
	}{
		{"fires again after being false", above, []float64{9, 11, 12, 9, 11}, 4, []string{"2026-12-02", "2026-12-05"}},
		{"true before the window", above, []float64{11, 12, 9, 11}, 3, []string{"2026-12-04"}},
		{"window covers all candles", above, []float64{11, 12}, 30, []string{"2026-12-01"}},
		{"crossing on the first day", `{"left": {"price": {}}, "op": "crosses_above", "right": {"value": 10}}`, []float64{9, 11, 12}, 2, []string{"2026-12-02"}},
		{"no candles", above, nil, 30, nil},
		{"indicator from the API", `{"left": {"indicator": {"name": "atr", "interval": "1day"}}, "op": "gt", "right": {"value": 10}}`, []float64{9, 11}, 1, []string{"2026-12-02"}},
		{"own indicator", `{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 2}}, "op": "gt", "right": {"value": 10}}`, []float64{9, 10, 12}, 2, []string{"2026-12-03"}},
		{"missing field", above10, []float64{9, 11}, 1, nil},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			firings, err := Backtest(t.Context(), &fake{closes: test.closes}, parse(t, test.condition), test.days)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, f := range firings {
				got = append(got, f.Date)
			}
			if !slices.Equal(got, test.want) {
				t.Errorf("got %v, want %v", got, test.want)
			}
		})
	}
}

func TestBacktestRejectsIntraday(t *testing.T) {
	r := parse(t, `{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "gt", "right": {"value": 10}}`)
	if _, err := Backtest(t.Context(), &fake{}, r, 30); err == nil {
		t.Error("accepted")
	}
}

// TestWorkerEvaluatesEveryCandleOnce restarts the worker between candles and
// lets fetches fail.
func TestWorkerEvaluatesEveryCandleOnce(t *testing.T) {
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	rules := &rule.Repository{DB: db, Parser: &rule.Parser{Indicators: indicator.NewCatalogue(), Endpoints: []string{"earnings"}}}
	alerts, err := alert.NewRepository(db)
	if err != nil {
		t.Fatal(err)
	}
	data := &fake{closes: []float64{11, 9, 11}, field: rule.Of(1)}
	r := parse(t, above10)
	r.ID, r.UserID = "r1", "trader"
	if err := rules.Insert(r); err != nil {
		t.Fatal(err)
	}
	pass := func() {
		t.Helper()
		if err := NewWorker(db, rules, alerts, data).pass(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(want ...string) {
		t.Helper()
		list, err := alerts.Since(t.Context(), "trader", math.MinInt64)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, a := range list {
			got = append(got, timefmt.Format(a.TriggeredAt)[:10])
		}
		if !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	}
	data.err = errors.New("API is down")
	pass()
	expect()
	data.err = nil
	pass()
	expect("2026-12-03") // a new rule looks only at the latest candle
	pass()
	expect("2026-12-03")
	data.closes = append(data.closes, 12)
	pass() // still true
	expect("2026-12-03")
	data.closes = append(data.closes, 9, 11, 9, 11) // four candles during downtime
	pass()
	pass()
	expect("2026-12-03", "2026-12-06", "2026-12-08")
	if err := rules.Delete("trader", "r1"); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWorker(db, rules, alerts, data).check(t.Context(), r, "AAPL", rule.Progress{LastCandle: "2026-12-01"}); err != nil {
		t.Errorf("a rule deleted during the check: %v", err)
	}
	expect("2026-12-03", "2026-12-06", "2026-12-08")
}
