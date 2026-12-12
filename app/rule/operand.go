package rule

import (
	"maps"
	"slices"
	"strings"

	"alertengine/app/indicator"
	"alertengine/platform/decode"
)

// Status says whether an operand has a value.
type Status uint8

const (
	// Missing data does not exist, so comparisons with it are false.
	Missing Status = iota
	// NotReady data exists but is still loading, so the engine cannot judge
	// the rule yet and leaves its state alone.
	NotReady
	// OK means the value can be used.
	OK
)

// Value is the value of an operand at one moment.
type Value struct {
	Number float64
	Status Status
}

// Of returns a usable value.
func Of(n float64) Value { return Value{Number: n, Status: OK} }

// Source provides the market data of one symbol at one moment.
type Source interface {
	Price() Value
	Indicator(*indicator.Spec) Value
	Field(Field) Value
}

// Operand is one side of a comparison.
type Operand interface {
	Value(Source) Value
	// Label names the operand in the values of an alert; empty leaves it out.
	Label() string
}

// Field is a path into the response of a fundamentals endpoint.
type Field struct {
	Endpoint string
	Path     []string
}

type (
	constant         float64
	price            struct{}
	indicatorOperand struct{ spec *indicator.Spec }
	fieldOperand     struct{ field Field }
)

func (c constant) Value(Source) Value { return Of(float64(c)) }
func (constant) Label() string        { return "" }

func (price) Value(s Source) Value { return s.Price() }
func (price) Label() string        { return "price" }

func (o indicatorOperand) Value(s Source) Value { return s.Indicator(o.spec) }
func (o indicatorOperand) Label() string        { return o.spec.Label() }

func (o fieldOperand) Value(s Source) Value { return s.Field(o.field) }
func (o fieldOperand) Label() string {
	return o.field.Endpoint + "." + strings.Join(o.field.Path, ".")
}

// operandKinds maps the key of an operand to its parser. A new operand is
// registered here.
var operandKinds = map[string]func(*Parser, decode.Node) (Operand, error){
	"value": func(_ *Parser, n decode.Node) (Operand, error) {
		f, err := n.Number()
		return constant(f), err
	},
	"price": func(_ *Parser, n decode.Node) (Operand, error) {
		_, err := n.Object()
		return price{}, err
	},
	"indicator": func(p *Parser, n decode.Node) (Operand, error) {
		spec, err := p.Indicators.Parse(n)
		if err != nil {
			return nil, err
		}
		if spec.Interval != indicator.Daily && spec.NewCalculator() == nil {
			return nil, n.Errorf("%s is not supported on the stream; use sma, ema, rsi, macd, bbands or roc on closing prices, or interval \"1day\"", spec.Series())
		}
		return indicatorOperand{spec}, nil
	},
	"field": parseField,
}

func parseField(p *Parser, n decode.Node) (Operand, error) {
	text, err := n.Text()
	if err != nil {
		return nil, err
	}
	parts := strings.Split(text, ".")
	if !slices.Contains(p.Endpoints, parts[0]) {
		return nil, n.Errorf("unknown endpoint %q%s", parts[0], decode.Hint(parts[0], p.Endpoints))
	}
	if len(parts) < 2 || slices.Contains(parts, "") {
		return nil, n.Errorf("%q must be an endpoint and a path, for example \"earnings.earnings.0.surprise_prc\"", text)
	}
	return fieldOperand{Field{Endpoint: parts[0], Path: parts[1:]}}, nil
}

func (p *Parser) operand(n decode.Node) (Operand, error) {
	kinds := slices.Sorted(maps.Keys(operandKinds))
	members, err := n.Object(kinds...)
	if err != nil {
		return nil, err
	}
	if len(members) != 1 {
		return nil, n.Errorf("must have exactly one of %s", strings.Join(kinds, ", "))
	}
	for kind, member := range members {
		return operandKinds[kind](p, member)
	}
	panic("unreachable: members has one entry")
}
