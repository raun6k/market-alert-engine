// Package rule holds the rules traders create: their schema, validation,
// evaluation and storage.
package rule

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"strings"
	"unicode/utf8"

	"alertengine/app/indicator"
	"alertengine/platform/decode"
	"alertengine/platform/fault"
)

const (
	maxSymbols    = 1000
	maxNameLength = 200
	maxSymbolSize = 50
)

// EvalPrefix marks symbols that exist only for POST /eval/ticks.
const EvalPrefix = "EVAL:"

// Kind says which path evaluates a rule. Every rule has exactly one, so it
// cannot fire from both.
type Kind string

// The kinds of rules.
const (
	Stream Kind = "stream"
	Daily  Kind = "daily"
)

// Rule is a validated rule.
type Rule struct {
	ID        string
	UserID    string
	Name      string
	Symbols   []string
	Kind      Kind
	Condition Condition
	// Source is the condition as the trader wrote it.
	Source    jsontext.Value
	CreatedAt int64
}

// Indicators returns the indicators the rule uses.
func (r *Rule) Indicators() []*indicator.Spec {
	var specs []*indicator.Spec
	r.Condition.Operands(func(o Operand) {
		if i, ok := o.(indicatorOperand); ok {
			specs = append(specs, i.spec)
		}
	})
	return specs
}

// Fields returns the fundamentals the rule uses.
func (r *Rule) Fields() []Field {
	var fields []Field
	r.Condition.Operands(func(o Operand) {
		if f, ok := o.(fieldOperand); ok {
			fields = append(fields, f.field)
		}
	})
	return fields
}

// Parser validates rules.
type Parser struct {
	Indicators *indicator.Catalogue
	// Endpoints lists the fundamentals endpoints a "field" may start with.
	Endpoints []string
}

// Parse validates the body of a request that creates a rule.
func (p *Parser) Parse(body []byte) (*Rule, error) {
	root, err := decode.Parse(body)
	if err != nil {
		return nil, err
	}
	members, err := root.Object("name", "symbols", "condition")
	if err != nil {
		return nil, err
	}
	for _, name := range []string{"name", "symbols", "condition"} {
		if _, ok := members[name]; !ok {
			return nil, root.Errorf("%q is missing; a rule needs \"name\", \"symbols\" and \"condition\"", name)
		}
	}
	r := &Rule{}
	if r.Name, err = members["name"].Text(); err != nil {
		return nil, err
	}
	if utf8.RuneCountInString(r.Name) > maxNameLength {
		return nil, members["name"].Errorf("must be at most %d characters", maxNameLength)
	}
	if r.Symbols, err = parseSymbols(members["symbols"]); err != nil {
		return nil, err
	}
	if err := p.condition(r, members["condition"]); err != nil {
		return nil, err
	}
	var source struct {
		Condition jsontext.Value `json:"condition"`
	}
	if err := json.Unmarshal(body, &source); err != nil {
		return nil, fault.Invalidf("request body is not valid JSON")
	}
	r.Source = source.Condition
	return r, nil
}

func (p *Parser) condition(r *Rule, n decode.Node) error {
	var err error
	if r.Condition, err = (&conditionParser{Parser: p}).parse(n, 1); err != nil {
		return err
	}
	daily, intraday := len(r.Fields()) > 0, ""
	for _, spec := range r.Indicators() {
		if spec.Interval == indicator.Daily {
			daily = true
		} else {
			intraday = spec.Interval
		}
	}
	r.Kind = Stream
	if daily {
		r.Kind = Daily
	}
	if daily && intraday != "" {
		return n.Errorf("a rule cannot mix %q indicators with \"1day\" indicators or \"field\"; create one rule for each", intraday)
	}
	i := slices.IndexFunc(r.Symbols, IsEval)
	if daily && i >= 0 {
		return fault.Invalidf("symbols[%d]: %s has no daily data; use \"price\" or 1min, 5min and 1h indicators with EVAL: symbols", i, r.Symbols[i])
	}
	return nil
}

// IsEval reports whether the symbol gets its ticks only from /eval/ticks.
func IsEval(symbol string) bool { return strings.HasPrefix(symbol, EvalPrefix) }

func parseSymbols(n decode.Node) ([]string, error) {
	nodes, err := n.Array()
	if err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return nil, n.Errorf("must contain at least one symbol, for example \"EUR/USD\"")
	}
	if len(nodes) > maxSymbols {
		return nil, n.Errorf("must contain at most %d symbols, got %d; split them into several rules", maxSymbols, len(nodes))
	}
	seen := make(map[string]bool, len(nodes))
	symbols := make([]string, len(nodes))
	for i, node := range nodes {
		symbol, err := ParseSymbol(node)
		if err != nil {
			return nil, err
		}
		if seen[symbol] {
			return nil, node.Errorf("%s is listed twice", symbol)
		}
		seen[symbol] = true
		symbols[i] = symbol
	}
	return symbols, nil
}

// ParseSymbol validates the form of a symbol. Commas and control characters
// would change the meaning of a request to the data provider.
func ParseSymbol(n decode.Node) (string, error) {
	symbol, err := n.Text()
	if err != nil {
		return "", err
	}
	if len(symbol) > maxSymbolSize {
		return "", n.Errorf("must be at most %d bytes", maxSymbolSize)
	}
	if symbol == EvalPrefix || strings.ContainsFunc(symbol, func(r rune) bool { return r <= ' ' || r == ',' || r == 0x7f }) {
		return "", n.Errorf("%q is not a symbol; use a form such as \"AAPL\", \"EUR/USD\" or \"EVAL:A\"", symbol)
	}
	return symbol, nil
}
