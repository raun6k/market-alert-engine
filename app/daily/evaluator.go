// Package daily evaluates rules on daily candles: in a backtest over past
// days, and once for every new candle.
package daily

import (
	"context"
	"fmt"
	"log/slog"

	"alertengine/app/indicator"
	"alertengine/app/marketdata"
	"alertengine/app/rule"
	"alertengine/platform/fault"
)

// Data provides daily series and fundamentals.
type Data interface {
	Closes(ctx context.Context, symbol string, n int, p *marketdata.Priority) (marketdata.Series, error)
	Indicator(ctx context.Context, symbol string, spec *indicator.Spec, n int, p *marketdata.Priority) (marketdata.Series, error)
	Field(ctx context.Context, symbol string, f rule.Field, p *marketdata.Priority) (rule.Value, error)
}

// Firing is a rule that became true on a candle.
type Firing struct {
	Symbol string
	Date   string
	Values map[string]float64
}

// history is everything a rule needs to know about one symbol.
type history struct {
	closes     marketdata.Series
	indicators map[string]map[string]float64 // by calculation and line, then date
	fields     map[string]rule.Value
}

// load fetches the data of a rule for at least the last n candles.
func load(ctx context.Context, data Data, r *rule.Rule, symbol string, n int, p *marketdata.Priority) (*history, error) {
	need := n
	for _, spec := range r.Indicators() {
		need = max(need, n+spec.Warmup())
	}
	closes, err := data.Closes(ctx, symbol, need, p)
	if err != nil {
		return nil, fmt.Errorf("daily candles of %s: %w", symbol, err)
	}
	h := &history{closes: closes, indicators: map[string]map[string]float64{}, fields: map[string]rule.Value{}}
	for _, spec := range r.Indicators() {
		key := lineKey(spec)
		if h.indicators[key] != nil {
			continue
		}
		if calc := spec.NewCalculator(); calc != nil {
			h.indicators[key] = compute(calc, spec.Output, closes.Points)
			continue
		}
		series, err := data.Indicator(ctx, symbol, spec, n, p)
		if err != nil {
			return nil, fmt.Errorf("%s of %s: %w", spec.Label(), symbol, err)
		}
		values := make(map[string]float64, len(series.Points))
		for _, point := range series.Points {
			values[point.Date] = point.Value
		}
		h.indicators[key] = values
	}
	for _, f := range r.Fields() {
		key := fieldKey(f)
		if _, ok := h.fields[key]; ok {
			continue
		}
		if h.fields[key], err = data.Field(ctx, symbol, f, p); err != nil {
			return nil, fmt.Errorf("%s of %s: %w", f.Endpoint, symbol, err)
		}
	}
	return h, nil
}

func lineKey(spec *indicator.Spec) string { return spec.Series() + "." + spec.Output }

func fieldKey(f rule.Field) string { return fmt.Sprint(f.Endpoint, f.Path) }

func compute(calc indicator.Calculator, output string, points []marketdata.Point) map[string]float64 {
	values := make(map[string]float64, len(points))
	for _, point := range points {
		calc.Push(point.Value)
		if v, ok := calc.Value(output); ok {
			values[point.Date] = v
		}
	}
	return values
}

// day is a rule.Source for one candle. An index of -1 has no data.
type day struct {
	*history
	index int
}

func (d day) Price() rule.Value {
	if d.index < 0 {
		return rule.Value{}
	}
	return rule.Of(d.closes.Points[d.index].Value)
}

func (d day) Indicator(spec *indicator.Spec) rule.Value {
	if d.index < 0 {
		return rule.Value{}
	}
	if v, ok := d.indicators[lineKey(spec)][d.closes.Points[d.index].Date]; ok {
		return rule.Of(v)
	}
	return rule.Value{}
}

// Field is the current value on every day.
func (d day) Field(f rule.Field) rule.Value { return d.fields[fieldKey(f)] }

// eval evaluates the rule on one candle.
func (h *history) eval(r *rule.Rule, index int) bool {
	return r.Condition.Eval(day{h, index}, day{h, index - 1}) == rule.True
}

// run evaluates the candles from index on, starting from a known state, and
// returns the firings and the final state.
func (h *history) run(r *rule.Rule, symbol string, from int, firing bool) ([]Firing, bool) {
	var firings []Firing
	for i := from; i < len(h.closes.Points); i++ {
		holds := h.eval(r, i)
		if holds && !firing {
			firings = append(firings, Firing{symbol, h.closes.Points[i].Date, rule.Values(r.Condition, day{h, i})})
		}
		firing = holds
	}
	return firings, firing
}

// Backtest returns what the rule would have fired over each symbol's last n
// trading days. The candle before the window sets the starting state.
func Backtest(ctx context.Context, data Data, r *rule.Rule, days int) ([]Firing, error) {
	for _, spec := range r.Indicators() {
		if spec.Interval != indicator.Daily {
			return nil, fault.Invalidf("backtest runs on daily candles, but this rule uses %s; create the rule with interval \"1day\" to backtest it", spec.Label())
		}
	}
	var all []Firing
	for i, symbol := range r.Symbols {
		if rule.IsEval(symbol) {
			return nil, fault.Invalidf("symbols[%d]: %s has no daily candles to backtest", i, symbol)
		}
		h, err := load(ctx, data, r, symbol, days+1, marketdata.User())
		if err != nil {
			slog.Warn("backtest without data", "rule", r.ID, "err", err)
			return nil, fault.Unavailablef("market data for %s is not available at the moment; try again in a minute", symbol)
		}
		from := max(0, len(h.closes.Points)-days)
		firings, _ := h.run(r, symbol, from, from > 0 && h.eval(r, from-1))
		all = append(all, firings...)
	}
	return all, nil
}
