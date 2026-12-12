package rule

import (
	"maps"
	"slices"

	"alertengine/platform/decode"
)

const (
	maxDepth       = 100
	maxComparisons = 500
)

// Truth is the result of a condition. Unknown means that data is still
// loading; treating it as false would re-arm a firing rule and repeat its alert.
type Truth uint8

// The three results, ordered so that all is the minimum and any the maximum.
const (
	False Truth = iota
	Unknown
	True
)

// Condition is a node of the rule tree.
type Condition interface {
	// Eval compares the current data with, for crossings, the data at the
	// previous tick or candle.
	Eval(now, before Source) Truth
	// Operands calls visit for every operand in the tree.
	Operands(visit func(Operand))
}

type (
	allOf      []Condition
	anyOf      []Condition
	comparison struct {
		left, right Operand
		operator    operator
	}
)

func (c allOf) Eval(now, before Source) Truth {
	result := True
	for _, child := range c {
		if result = min(result, child.Eval(now, before)); result == False {
			break
		}
	}
	return result
}

func (c allOf) Operands(visit func(Operand)) {
	for _, child := range c {
		child.Operands(visit)
	}
}

func (c anyOf) Eval(now, before Source) Truth {
	result := False
	for _, child := range c {
		if result = max(result, child.Eval(now, before)); result == True {
			break
		}
	}
	return result
}

func (c anyOf) Operands(visit func(Operand)) {
	for _, child := range c {
		child.Operands(visit)
	}
}

func (c comparison) Eval(now, before Source) Truth {
	return c.operator(pair{c.left.Value(now), c.right.Value(now)}, func() pair {
		return pair{c.left.Value(before), c.right.Value(before)}
	})
}

func (c comparison) Operands(visit func(Operand)) {
	visit(c.left)
	visit(c.right)
}

type pair struct{ left, right Value }

func (p pair) status() Status { return min(p.left.Status, p.right.Status) }

// operator judges the current values. before returns the previous ones, which
// only crossings need.
type operator func(now pair, before func() pair) Truth

// operators maps names to operators. A new operator is registered here.
var operators = map[string]operator{
	"gt":            level(func(l, r float64) bool { return l > r }),
	"gte":           level(func(l, r float64) bool { return l >= r }),
	"lt":            level(func(l, r float64) bool { return l < r }),
	"lte":           level(func(l, r float64) bool { return l <= r }),
	"crosses_above": crossing(func(l, r float64) bool { return l > r }),
	"crosses_below": crossing(func(l, r float64) bool { return l < r }),
}

func truth(b bool) Truth {
	if b {
		return True
	}
	return False
}

func level(holds func(l, r float64) bool) operator {
	return func(now pair, _ func() pair) Truth {
		switch now.status() {
		case Missing:
			return False
		case NotReady:
			return Unknown
		default:
			return truth(holds(now.left.Number, now.right.Number))
		}
	}
}

// crossing is true when the comparison holds now and did not hold before. With
// no previous values there is nothing to cross from.
func crossing(holds func(l, r float64) bool) operator {
	current := level(holds)
	return func(now pair, before func() pair) Truth {
		if t := current(now, nil); t != True {
			return t
		}
		previous := before()
		return truth(previous.status() == OK && !holds(previous.left.Number, previous.right.Number))
	}
}

// Values returns the operand values behind a firing, keyed by label.
func Values(c Condition, s Source) map[string]float64 {
	values := map[string]float64{}
	c.Operands(func(o Operand) {
		if v := o.Value(s); o.Label() != "" && v.Status == OK {
			values[o.Label()] = v.Number
		}
	})
	return values
}

// conditionParser counts comparisons, so that a small request cannot create a
// rule that is expensive to check on every tick.
type conditionParser struct {
	*Parser
	comparisons int
}

func (p *conditionParser) parse(n decode.Node, depth int) (Condition, error) {
	if depth > maxDepth {
		return nil, n.Errorf("is nested deeper than %d levels; flatten the condition", maxDepth)
	}
	members, err := n.Object("all", "any", "left", "op", "right")
	if err != nil {
		return nil, err
	}
	allNode, isAll := members["all"]
	anyNode, isAny := members["any"]
	switch {
	case (isAll || isAny) && len(members) > 1:
		return nil, n.Errorf("must be exactly one of \"all\", \"any\" or a comparison with \"left\", \"op\" and \"right\"")
	case isAll:
		children, err := p.children(allNode, depth)
		return allOf(children), err
	case isAny:
		children, err := p.children(anyNode, depth)
		return anyOf(children), err
	default:
		return p.comparison(n, members)
	}
}

func (p *conditionParser) children(n decode.Node, depth int) ([]Condition, error) {
	nodes, err := n.Array()
	if err != nil {
		return nil, err
	}
	if len(nodes) == 0 {
		return nil, n.Errorf("must contain at least one condition")
	}
	children := make([]Condition, len(nodes))
	for i, node := range nodes {
		if children[i], err = p.parse(node, depth+1); err != nil {
			return nil, err
		}
	}
	return children, nil
}

func (p *conditionParser) comparison(n decode.Node, members map[string]decode.Node) (Condition, error) {
	if p.comparisons++; p.comparisons > maxComparisons {
		return nil, n.Errorf("the condition has more than %d comparisons; split it into several rules", maxComparisons)
	}
	for _, name := range []string{"left", "op", "right"} {
		if _, ok := members[name]; !ok {
			return nil, n.Errorf("%q is missing; a comparison needs \"left\", \"op\" and \"right\"", name)
		}
	}
	name, err := members["op"].Text()
	if err != nil {
		return nil, err
	}
	op, ok := operators[name]
	if !ok {
		return nil, members["op"].Errorf("unknown operator %q%s", name, decode.Hint(name, slices.Sorted(maps.Keys(operators))))
	}
	left, err := p.operand(members["left"])
	if err != nil {
		return nil, err
	}
	right, err := p.operand(members["right"])
	if err != nil {
		return nil, err
	}
	return comparison{left, right, op}, nil
}
