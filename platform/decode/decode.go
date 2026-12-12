// Package decode walks a JSON request body and reports problems by the path of
// the offending value, so a person or an agent can fix the request from the
// message alone.
package decode

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"alertengine/platform/fault"
)

// Node is a JSON value together with its path in the request body.
type Node struct {
	Path  string
	value any
}

// Parse reads a JSON document. Duplicate object keys are errors.
func Parse(body []byte) (Node, error) {
	var v any
	err := json.Unmarshal(body, &v)
	if err == nil {
		return Node{value: v}, nil
	}
	syntax, ok := errors.AsType[*jsontext.SyntacticError](err)
	switch {
	case len(strings.TrimSpace(string(body))) == 0:
		return Node{}, fault.Invalidf("request body is empty; send a JSON object")
	case ok && errors.Is(syntax.Err, jsontext.ErrDuplicateName):
		return Node{}, fault.Invalidf("request body has a duplicate key at %s; send each key once", syntax.JSONPointer)
	case ok:
		return Node{}, fault.Invalidf("request body is not valid JSON: %v at byte %d", syntax.Err, syntax.ByteOffset)
	default:
		return Node{}, fault.Invalidf("request body is not valid JSON")
	}
}

// Errorf reports a problem with this node.
func (n Node) Errorf(format string, args ...any) error {
	path := n.Path
	if path == "" {
		path = "request body"
	}
	return fault.Invalidf("%s: %s", path, fmt.Sprintf(format, args...))
}

// Object returns the members of a JSON object and rejects names that are not
// allowed.
func (n Node) Object(allowed ...string) (map[string]Node, error) {
	members, err := n.Members()
	if err != nil {
		return nil, err
	}
	for _, name := range slices.Sorted(maps.Keys(members)) {
		if !slices.Contains(allowed, name) {
			return nil, members[name].Errorf("unknown field%s", Hint(name, allowed))
		}
	}
	return members, nil
}

// Members returns the members of a JSON object, whatever their names.
func (n Node) Members() (map[string]Node, error) {
	object, ok := n.value.(map[string]any)
	if !ok {
		return nil, n.Errorf("must be an object, got %s", n.kind())
	}
	members := make(map[string]Node, len(object))
	for name, value := range object {
		path := name
		if n.Path != "" {
			path = n.Path + "." + name
		}
		members[name] = Node{Path: path, value: value}
	}
	return members, nil
}

// Array returns the elements of a JSON array.
func (n Node) Array() ([]Node, error) {
	array, ok := n.value.([]any)
	if !ok {
		return nil, n.Errorf("must be an array, got %s", n.kind())
	}
	nodes := make([]Node, len(array))
	for i, value := range array {
		nodes[i] = Node{Path: fmt.Sprintf("%s[%d]", n.Path, i), value: value}
	}
	return nodes, nil
}

// Text returns a string that is not blank.
func (n Node) Text() (string, error) {
	s, ok := n.value.(string)
	if !ok {
		return "", n.Errorf("must be a string, got %s", n.kind())
	}
	if strings.TrimSpace(s) == "" {
		return "", n.Errorf("must not be empty")
	}
	return s, nil
}

// Number returns a JSON number.
func (n Node) Number() (float64, error) {
	f, ok := n.value.(float64)
	if !ok {
		return 0, n.Errorf("must be a number, got %s", n.kind())
	}
	return f, nil
}

// Bool returns a JSON boolean.
func (n Node) Bool() (bool, error) {
	b, ok := n.value.(bool)
	if !ok {
		return false, n.Errorf("must be true or false, got %s", n.kind())
	}
	return b, nil
}

func (n Node) kind() string {
	switch n.value.(type) {
	case nil:
		return "null"
	case bool:
		return "a boolean"
	case float64:
		return "a number"
	case string:
		return "a string"
	case []any:
		return "an array"
	default:
		return "an object"
	}
}

// Hint suggests the valid name that was probably meant, or lists all of them.
func Hint(name string, valid []string) string {
	best, bestDistance := "", 3
	for _, candidate := range valid {
		d := distance(normalise(name), normalise(candidate))
		if d < bestDistance && d < len(candidate)/2+1 {
			best, bestDistance = candidate, d
		}
	}
	if best != "" {
		return fmt.Sprintf(", did you mean %q?", best)
	}
	return "; use one of " + strings.Join(valid, ", ")
}

func normalise(s string) string {
	return strings.ToLower(strings.NewReplacer("_", "", "-", "", " ", "").Replace(s))
}

// distance is the Levenshtein distance between a and b.
func distance(a, b string) int {
	row := make([]int, len(b)+1)
	for j := range row {
		row[j] = j
	}
	for i := range len(a) {
		diagonal := row[0]
		row[0] = i + 1
		for j := range len(b) {
			cost := diagonal
			if a[i] != b[j] {
				cost++
			}
			diagonal = row[j+1]
			row[j+1] = min(cost, row[j]+1, row[j+1]+1)
		}
	}
	return row[len(b)]
}
