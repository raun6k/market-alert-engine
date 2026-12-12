package rule

import (
	"fmt"
	"strings"
	"testing"

	"alertengine/app/indicator"
	"alertengine/platform/fault"
)

func testParser() *Parser {
	return &Parser{Indicators: indicator.NewCatalogue(), Endpoints: []string{"earnings", "statistics"}}
}

func body(condition string) string {
	return fmt.Sprintf(`{"name": "n", "symbols": ["EUR/USD"], "condition": %s}`, condition)
}

func comparisonWith(left string) string {
	return body(fmt.Sprintf(`{"left": %s, "op": "gt", "right": {"value": 1}}`, left))
}

func TestParseRejects(t *testing.T) {
	const valid = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
	tests := map[string]struct{ body, want string }{
		"empty body":            {``, `request body is empty`},
		"broken JSON":           {`{"name": `, `request body is not valid JSON`},
		"not an object":         {`[]`, `request body: must be an object, got an array`},
		"duplicate key":         {`{"name": "a", "name": "b"}`, `duplicate key at /name`},
		"missing name":          {`{"symbols": ["A"], "condition": ` + valid + `}`, `"name" is missing`},
		"blank name":            {`{"name": " ", "symbols": ["A"], "condition": ` + valid + `}`, `name: must not be empty`},
		"missing symbols":       {`{"name": "n", "condition": ` + valid + `}`, `"symbols" is missing`},
		"empty symbols":         {`{"name": "n", "symbols": [], "condition": ` + valid + `}`, `symbols: must contain at least one`},
		"duplicate symbol":      {`{"name": "n", "symbols": ["A", "A"], "condition": ` + valid + `}`, `symbols[1]: A is listed twice`},
		"symbol not a string":   {`{"name": "n", "symbols": [1], "condition": ` + valid + `}`, `symbols[0]: must be a string, got a number`},
		"symbol with comma":     {`{"name": "n", "symbols": ["A,B"], "condition": ` + valid + `}`, `symbols[0]: "A,B" is not a symbol`},
		"missing condition":     {`{"name": "n", "symbols": ["A"]}`, `"condition" is missing`},
		"unknown field":         {`{"name": "n", "symbol": ["A"]}`, `symbol: unknown field, did you mean "symbols"?`},
		"null condition":        {body(`null`), `condition: must be an object, got null`},
		"empty condition":       {body(`{}`), `condition: "left" is missing`},
		"missing left":          {body(`{"op": "gt", "right": {"value": 1}}`), `condition: "left" is missing`},
		"missing op":            {body(`{"left": {"price": {}}, "right": {"value": 1}}`), `condition: "op" is missing`},
		"missing right":         {body(`{"left": {"price": {}}, "op": "gt"}`), `condition: "right" is missing`},
		"unknown operator":      {body(`{"left": {"price": {}}, "op": "between", "right": {"value": 1}}`), `condition.op: unknown operator "between"; use one of crosses_above`},
		"misspelled operator":   {body(`{"left": {"price": {}}, "op": "cross_above", "right": {"value": 1}}`), `did you mean "crosses_above"?`},
		"empty all":             {body(`{"all": []}`), `condition.all: must contain at least one condition`},
		"empty any":             {body(`{"any": []}`), `condition.any: must contain at least one condition`},
		"all not an array":      {body(`{"all": {}}`), `condition.all: must be an array`},
		"all and any":           {body(`{"all": [` + valid + `], "any": [` + valid + `]}`), `condition: must be exactly one of`},
		"all and comparison":    {body(`{"all": [` + valid + `], "op": "gt"}`), `condition: must be exactly one of`},
		"nested error":          {body(`{"all": [` + valid + `, {"any": [{"left": {"price": {}}, "op": "gt"}]}]}`), `condition.all[1].any[0]: "right" is missing`},
		"too deep":              {body(strings.Repeat(`{"all": [`, 200) + valid + strings.Repeat(`]}`, 200)), `is nested deeper than 100 levels`},
		"unknown operand":       {comparisonWith(`{"vibes": {}}`), `condition.left.vibes: unknown field`},
		"no operand":            {comparisonWith(`{}`), `condition.left: must have exactly one of`},
		"two operands":          {comparisonWith(`{"price": {}, "value": 1}`), `condition.left: must have exactly one of`},
		"null value":            {comparisonWith(`{"value": null}`), `condition.left.value: must be a number, got null`},
		"text value":            {comparisonWith(`{"value": "1"}`), `condition.left.value: must be a number, got a string`},
		"price with parameters": {comparisonWith(`{"price": {"x": 1}}`), `condition.left.price.x: unknown field`},
		"indicator without name": {comparisonWith(`{"indicator": {"interval": "1min"}}`),
			`condition.left.indicator: "name" is missing`},
		"unknown indicator": {comparisonWith(`{"indicator": {"name": "rsii", "interval": "1min"}}`),
			`condition.left.indicator.name: unknown indicator "rsii", did you mean "rsi"?`},
		"missing interval":     {comparisonWith(`{"indicator": {"name": "rsi"}}`), `"interval" is missing`},
		"unsupported interval": {comparisonWith(`{"indicator": {"name": "rsi", "interval": "13min"}}`), `unsupported interval "13min"; use one of 1min, 5min, 1h, 1day`},
		"unknown output":       {comparisonWith(`{"indicator": {"name": "macd", "interval": "1h", "output": "signal"}}`), `unknown output "signal"; use one of macd, macd_signal, macd_hist`},
		"misspelled parameter": {comparisonWith(`{"indicator": {"name": "rsi", "interval": "1h", "timePeriod": 14}}`), `condition.left.indicator.timePeriod: unknown field, did you mean "time_period"?`},
		"parameter of another indicator": {comparisonWith(`{"indicator": {"name": "macd", "interval": "1h", "time_period": 14}}`),
			`condition.left.indicator.time_period: unknown field`},
		"fractional period": {comparisonWith(`{"indicator": {"name": "rsi", "interval": "1h", "time_period": 1.5}}`), `must be a whole number`},
		"zero period":       {comparisonWith(`{"indicator": {"name": "rsi", "interval": "1h", "time_period": 0}}`), `must be between 1 and 2000`},
		"huge period":       {comparisonWith(`{"indicator": {"name": "sma", "interval": "1h", "time_period": 1e9}}`), `must be between 1 and 2000`},
		"series on stream":  {comparisonWith(`{"indicator": {"name": "sma", "interval": "1h", "series_type": "high"}}`), `is not supported on the stream`},
		"API indicator on stream": {comparisonWith(`{"indicator": {"name": "atr", "interval": "5min"}}`),
			`is not supported on the stream`},
		"unknown endpoint":   {comparisonWith(`{"field": "earning.x"}`), `condition.left.field: unknown endpoint "earning", did you mean "earnings"?`},
		"field without path": {comparisonWith(`{"field": "earnings"}`), `must be an endpoint and a path`},
		"mixed kinds": {body(`{"all": [{"left": {"indicator": {"name": "rsi", "interval": "5min"}}, "op": "lt", "right": {"value": 1}},
			{"left": {"field": "earnings.x"}, "op": "gt", "right": {"value": 1}}]}`), `cannot mix "5min" indicators`},
		"eval symbol in daily rule": {`{"name": "n", "symbols": ["AAPL", "EVAL:A"], "condition": {"left": {"field": "earnings.x"}, "op": "gt", "right": {"value": 1}}}`,
			`symbols[1]: EVAL:A has no daily data`},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := testParser().Parse([]byte(test.body))
			if err == nil {
				t.Fatal("accepted")
			}
			if !fault.Is(err, fault.Invalid) {
				t.Errorf("%v is not a validation error", err)
			}
			if !strings.Contains(err.Error(), test.want) {
				t.Errorf("got  %s\nwant %s", err, test.want)
			}
		})
	}
}

func TestParseKind(t *testing.T) {
	tests := map[string]Kind{
		`{"price": {}}`: Stream,
		`{"indicator": {"name": "macd", "interval": "5min", "output": "macd_signal"}}`:                  Stream,
		`{"indicator": {"name": "bbands", "interval": "1h", "time_period": 20, "sd": 2.5}}`:             Stream,
		`{"indicator": {"name": "rsi", "interval": "1day"}}`:                                            Daily,
		`{"indicator": {"name": "stoch", "interval": "1day", "fast_k_period": 14, "output": "slow_k"}}`: Daily,
		`{"field": "earnings.earnings.0.surprise_prc"}`:                                                 Daily,
	}
	for operand, want := range tests {
		r, err := testParser().Parse([]byte(comparisonWith(operand)))
		if err != nil {
			t.Errorf("%s: %v", operand, err)
		} else if r.Kind != want {
			t.Errorf("%s: got %s, want %s", operand, r.Kind, want)
		}
	}
}

// market is a Source in which indicators are not ready and fields are missing.
type market struct{ price Value }

func (m market) Price() Value                  { return m.price }
func (market) Indicator(*indicator.Spec) Value { return Value{Status: NotReady} }
func (market) Field(Field) Value               { return Value{} }

func TestEval(t *testing.T) {
	const (
		yes     = `{"left": {"value": 2}, "op": "gt", "right": {"value": 1}}`
		no      = `{"left": {"value": 1}, "op": "gt", "right": {"value": 2}}`
		loading = `{"left": {"indicator": {"name": "rsi", "interval": "1min"}}, "op": "gt", "right": {"value": 2}}`
		missing = `{"left": {"field": "earnings.x"}, "op": "gt", "right": {"value": 2}}`
	)
	price := func(op string) string {
		return fmt.Sprintf(`{"left": {"price": {}}, "op": %q, "right": {"value": 10}}`, op)
	}
	tests := []struct {
		condition   string
		before, now Value
		want        Truth
	}{
		{price("gt"), Value{}, Of(11), True},
		{price("gt"), Value{}, Of(10), False},
		{price("gte"), Value{}, Of(10), True},
		{price("lt"), Value{}, Of(9), True},
		{price("lt"), Value{}, Of(10), False},
		{price("lte"), Value{}, Of(10), True},
		{price("crosses_above"), Of(9), Of(11), True},
		{price("crosses_above"), Of(10), Of(11), True},
		{price("crosses_above"), Of(11), Of(12), False},
		{price("crosses_above"), Of(9), Of(10), False},
		{price("crosses_above"), Value{}, Of(11), False},
		{price("crosses_below"), Of(11), Of(9), True},
		{price("crosses_below"), Of(10), Of(9), True},
		{price("crosses_below"), Of(9), Of(8), False},
		{price("crosses_below"), Value{}, Of(9), False},
		{loading, Of(1), Of(1), Unknown},
		{missing, Of(1), Of(1), False},
		{`{"all": [` + loading + `, ` + no + `]}`, Of(1), Of(1), False},
		{`{"all": [` + loading + `, ` + yes + `]}`, Of(1), Of(1), Unknown},
		{`{"any": [` + loading + `, ` + yes + `]}`, Of(1), Of(1), True},
		{`{"any": [` + loading + `, ` + no + `]}`, Of(1), Of(1), Unknown},
		{`{"all": [` + yes + `, {"any": [` + no + `, ` + yes + `]}]}`, Of(1), Of(1), True},
	}
	for _, test := range tests {
		r, err := testParser().Parse([]byte(body(test.condition)))
		if err != nil {
			t.Fatal(err)
		}
		if got := r.Condition.Eval(market{test.now}, market{test.before}); got != test.want {
			t.Errorf("%s from %v to %v: got %d, want %d", test.condition, test.before, test.now, got, test.want)
		}
	}
}
