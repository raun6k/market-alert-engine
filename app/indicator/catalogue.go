package indicator

import (
	"encoding/json/v2"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"

	"alertengine/platform/decode"
)

const (
	maxPeriod = 2000 // the largest period the API can warm up in one request
	typeInt   = "int"
	typeFloat = "float"
	typeBool  = "bool"
)

// Definition describes an indicator.
type Definition struct {
	// Outputs lists the lines. Empty means not known.
	Outputs []string
	// Params lists the accepted parameters. Nil means not known.
	Params []Param
	// New builds a calculator, whose default line is the first of Outputs. Nil
	// means only the API computes it.
	New func(Args) Calculator
	// Windowed means that a value depends on the last period only, while the
	// others remember every candle since the start.
	Windowed bool
}

// Param describes one parameter of an indicator.
type Param struct {
	Name     string
	Type     string
	Default  string // empty means the API's default
	Options  []string
	Min, Max float64
}

func period(name, value string) Param {
	return Param{Name: name, Type: typeInt, Default: value, Min: 1, Max: maxPeriod}
}

var seriesType = Param{Name: "series_type", Default: "close", Options: []string{"open", "high", "low", "close"}}

// local holds the indicators the engine computes itself. To add one, write its
// Calculator and register it here.
var local = map[string]Definition{
	"sma": {Outputs: []string{"sma"}, Params: []Param{period("time_period", "9"), seriesType}, New: newSMA, Windowed: true},
	"ema": {Outputs: []string{"ema"}, Params: []Param{period("time_period", "9"), seriesType}, New: newEMA},
	"rsi": {Outputs: []string{"rsi"}, Params: []Param{period("time_period", "14"), seriesType}, New: newRSI},
	"roc": {Outputs: []string{"roc"}, Params: []Param{period("time_period", "9"), seriesType}, New: newROC, Windowed: true},
	"macd": {
		Outputs: []string{"macd", "macd_signal", "macd_hist"},
		Params:  []Param{period("fast_period", "12"), period("slow_period", "26"), period("signal_period", "9"), seriesType},
		New:     newMACD,
	},
	"bbands": {
		Outputs: []string{"upper_band", "middle_band", "lower_band"},
		Params: []Param{
			period("time_period", "20"), seriesType,
			{Name: "sd", Type: typeFloat, Default: "2", Min: 0.001, Max: 50},
			{Name: "ma_type", Default: "SMA", Options: []string{"SMA", "EMA", "WMA", "DEMA", "TEMA", "TRIMA", "KAMA", "MAMA", "T3MA"}},
		},
		New: newBBands, Windowed: true,
	},
}

// remoteNames lists the other API indicators. It lets the engine accept rules
// before, or without, loading the API's own catalogue, which adds parameters
// and outputs.
var remoteNames = strings.Fields(`ad add adosc adx adxr apo aroon aroonosc atr
avg avgprice beta bop cci ceil cmo coppock correl crsi dema div dpo dx exp
floor heikinashicandles hlc3 ht_dcperiod ht_dcphase ht_phasor ht_sine
ht_trendline ht_trendmode ichimoku kama keltner kst linearreg linearregangle
linearregintercept linearregslope ln log10 ma macd_slope macdext mama max
maxindex mcginley_dynamic medprice mfi midpoint midprice min minindex minmax
minmaxindex minus_di minus_dm mom mult natr obv percent_b pivot_points_hl
plus_di plus_dm ppo rocp rocr rocr100 rvol sar sarext sqrt stddev stoch stochf
stochrsi sub sum supertrend supertrend_heikinashicandles t3ma tema trange trima
tsf typprice ultosc var vwap wclprice willr wma`)

// Catalogue knows every indicator a rule may use.
type Catalogue struct {
	remote atomic.Pointer[map[string]Definition]
}

// NewCatalogue returns a catalogue that knows the names of API indicators but
// not yet their parameters.
func NewCatalogue() *Catalogue {
	remote := make(map[string]Definition, len(remoteNames))
	for _, name := range remoteNames {
		remote[name] = Definition{}
	}
	c := &Catalogue{}
	c.remote.Store(&remote)
	return c
}

func (c *Catalogue) find(name string) (Definition, bool) {
	if def, ok := local[name]; ok {
		return def, true
	}
	def, ok := (*c.remote.Load())[name]
	return def, ok
}

func (c *Catalogue) names() []string {
	names := slices.Collect(maps.Keys(local))
	return slices.Sorted(slices.Values(slices.AppendSeq(names, maps.Keys(*c.remote.Load()))))
}

// Load replaces the API indicators with the response of /technical_indicators.
func (c *Catalogue) Load(body []byte) error {
	var response struct {
		Data map[string]struct {
			Enabled    bool           `json:"enable"`
			Outputs    map[string]any `json:"output_values"`
			Parameters map[string]struct {
				Default any      `json:"default"`
				Max     *float64 `json:"max_range"`
				Min     *float64 `json:"min_range"`
				Range   []any    `json:"range"`
				Type    string   `json:"type"`
			} `json:"parameters"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &response); err != nil {
		return fmt.Errorf("decode indicator catalogue: %w", err)
	}
	if len(response.Data) == 0 {
		return fmt.Errorf("decode indicator catalogue: it is empty")
	}
	remote := maps.Clone(*c.remote.Load())
	for name, entry := range response.Data {
		if !entry.Enabled {
			continue
		}
		def := Definition{Outputs: slices.Sorted(maps.Keys(entry.Outputs)), Params: []Param{}}
		for paramName, p := range entry.Parameters {
			param := Param{Name: paramName, Type: p.Type, Min: math.Inf(-1), Max: math.Inf(1)}
			if p.Min != nil {
				param.Min = *p.Min
			}
			if p.Max != nil {
				param.Max = *p.Max
			}
			for _, option := range p.Range {
				param.Options = append(param.Options, fmt.Sprint(option))
			}
			def.Params = append(def.Params, param)
		}
		slices.SortFunc(def.Params, func(a, b Param) int { return strings.Compare(a.Name, b.Name) })
		remote[name] = def
	}
	c.remote.Store(&remote)
	return nil
}

func (d Definition) output(members map[string]decode.Node) (string, error) {
	node, ok := members["output"]
	if !ok {
		if d.New == nil {
			return "", nil // the catalogue does not say which line comes first
		}
		return d.Outputs[0], nil
	}
	output, err := node.Text()
	if err != nil {
		return "", err
	}
	if len(d.Outputs) > 0 && !slices.Contains(d.Outputs, output) {
		return "", node.Errorf("unknown output %q; use one of %s", output, strings.Join(d.Outputs, ", "))
	}
	return output, nil
}

func (d Definition) args(members map[string]decode.Node) (Args, error) {
	args := Args{}
	valid := []string{"name", "interval", "output"}
	for _, p := range d.Params {
		valid = append(valid, p.Name)
		if p.Default != "" {
			args[p.Name] = p.Default
		}
	}
	for _, name := range slices.Sorted(maps.Keys(members)) {
		if name == "name" || name == "interval" || name == "output" {
			continue
		}
		i := slices.IndexFunc(d.Params, func(p Param) bool { return p.Name == name })
		param := Param{Name: name, Min: math.Inf(-1), Max: math.Inf(1)}
		switch {
		case i >= 0:
			param = d.Params[i]
		case d.Params != nil:
			return nil, members[name].Errorf("unknown field%s", decode.Hint(name, valid))
		}
		value, err := param.parse(members[name])
		if err != nil {
			return nil, err
		}
		args[name] = value
	}
	return args, nil
}

func (p Param) parse(n decode.Node) (string, error) {
	if p.Type == typeBool {
		b, err := n.Bool()
		return strconv.FormatBool(b), err
	}
	numeric := p.Type == typeInt || p.Type == typeFloat
	if !numeric {
		if text, err := n.Text(); err == nil {
			return p.option(n, text)
		} else if p.Type != "" || len(p.Options) > 0 {
			return "", err
		}
	}
	f, err := n.Number()
	if err != nil {
		return "", err
	}
	if p.Type == typeInt && f != math.Trunc(f) {
		return "", n.Errorf("must be a whole number, got %v", f)
	}
	if f < p.Min || f > p.Max {
		return "", n.Errorf("must be between %v and %v, got %v", p.Min, p.Max, f)
	}
	return strconv.FormatFloat(f, 'f', -1, 64), nil
}

func (p Param) option(n decode.Node, text string) (string, error) {
	if len(p.Options) == 0 {
		return text, nil
	}
	i := slices.IndexFunc(p.Options, func(o string) bool { return strings.EqualFold(o, text) })
	if i < 0 {
		return "", n.Errorf("unknown value %q; use one of %s", text, strings.Join(p.Options, ", "))
	}
	return p.Options[i], nil
}
