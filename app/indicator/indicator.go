// Package indicator describes technical indicators: which exist, what they
// accept, and how the engine computes the ones it supports itself.
package indicator

import (
	"maps"
	"slices"
	"strconv"
	"strings"

	"alertengine/platform/decode"
)

// Daily is the interval of daily rules.
const Daily = "1day"

// StreamIntervals are the candle intervals the engine builds from ticks.
var StreamIntervals = []string{"1min", "5min", "1h"}

var intervals = append(slices.Clone(StreamIntervals), Daily)

// Args holds parameter values in the form the API expects in a query.
type Args map[string]string

// Int returns a parameter that was validated as a whole number.
func (a Args) Int(name string) int {
	n, _ := strconv.Atoi(a[name])
	return n
}

// Float returns a parameter that was validated as a number.
func (a Args) Float(name string) float64 {
	f, _ := strconv.ParseFloat(a[name], 64)
	return f
}

// Spec is an indicator with its parameters, as used in a rule.
type Spec struct {
	Name     string
	Interval string
	Args     Args
	// Output is the line to read. Empty means the first line in the API's
	// response, which is only known once the values are fetched.
	Output string

	series   string
	new      func(Args) Calculator
	windowed bool
}

// Series identifies the calculation, whatever line is read from it, so rules
// that differ only in output share one calculator.
func (s *Spec) Series() string { return s.series }

// Label names the value in an alert, for example "rsi(1day,time_period=14)".
func (s *Spec) Label() string {
	if s.Output == "" || s.Output == s.Name {
		return s.series
	}
	return s.series + "." + s.Output
}

// NewCalculator returns a fresh calculator, or nil when only the API can
// compute this indicator.
func (s *Spec) NewCalculator() Calculator {
	if s.new == nil || s.Args["series_type"] != "close" {
		return nil
	}
	return s.new(s.Args)
}

// Warmup is the number of candles after which the values no longer depend on
// where the history starts.
func (s *Spec) Warmup() int {
	longest := 0
	for name := range s.Args {
		if strings.HasSuffix(name, "_period") {
			longest += s.Args.Int(name)
		}
	}
	if s.windowed {
		return longest + 1
	}
	return min(5000, max(250, 10*longest))
}

// Parse reads the body of an "indicator" operand.
func (c *Catalogue) Parse(n decode.Node) (*Spec, error) {
	members, err := n.Members()
	if err != nil {
		return nil, err
	}
	nameNode, ok := members["name"]
	if !ok {
		return nil, n.Errorf("\"name\" is missing, for example \"rsi\"")
	}
	name, err := nameNode.Text()
	if err != nil {
		return nil, err
	}
	def, ok := c.find(name)
	if !ok {
		return nil, nameNode.Errorf("unknown indicator %q%s", name, decode.Hint(name, c.names()))
	}
	intervalNode, ok := members["interval"]
	if !ok {
		return nil, n.Errorf("\"interval\" is missing; use one of %s", strings.Join(intervals, ", "))
	}
	interval, err := intervalNode.Text()
	if err != nil {
		return nil, err
	}
	if !slices.Contains(intervals, interval) {
		return nil, intervalNode.Errorf("unsupported interval %q; use one of %s", interval, strings.Join(intervals, ", "))
	}
	spec := &Spec{Name: name, Interval: interval, new: def.New, windowed: def.Windowed}
	if spec.Output, err = def.output(members); err != nil {
		return nil, err
	}
	if spec.Args, err = def.args(members); err != nil {
		return nil, err
	}
	spec.series = seriesKey(spec)
	return spec, nil
}

func seriesKey(s *Spec) string {
	parts := []string{s.Interval}
	for _, name := range slices.Sorted(maps.Keys(s.Args)) {
		if s.new != nil && (name == "series_type" && s.Args[name] == "close" || name == "ma_type" && s.Args[name] == "SMA") {
			continue // the defaults add nothing for a reader
		}
		parts = append(parts, name+"="+s.Args[name])
	}
	return s.Name + "(" + strings.Join(parts, ",") + ")"
}
