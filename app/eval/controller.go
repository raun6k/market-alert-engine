// Package eval feeds ticks from HTTP requests into the engine.
package eval

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/app/engine"
	"alertengine/app/rule"
	"alertengine/platform/decode"
	"alertengine/platform/httpserver"
	"alertengine/platform/timefmt"
)

// maxSymbols bounds how many symbols one request can lock or create.
const maxSymbols = 1000

// Processor applies a batch of ticks completely or not at all.
type Processor interface {
	Process([]engine.Tick) error
}

// Controller serves POST /eval/ticks.
type Controller struct {
	Engine Processor
}

// Register adds the routes.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/eval/ticks", c.ticks)
}

func (c *Controller) ticks(g *gin.Context) {
	body, err := httpserver.Body(g)
	if err != nil {
		_ = g.Error(err)
		return
	}
	ticks, err := parse(body)
	if err != nil {
		_ = g.Error(err)
		return
	}
	if err := c.Engine.Process(ticks); err != nil {
		_ = g.Error(err)
		return
	}
	httpserver.JSON(g, http.StatusOK, map[string]int{"accepted": len(ticks)})
}

func parse(body []byte) ([]engine.Tick, error) {
	root, err := decode.Parse(body)
	if err != nil {
		return nil, err
	}
	members, err := root.Object("ticks")
	if err != nil {
		return nil, err
	}
	list, ok := members["ticks"]
	if !ok {
		return nil, root.Errorf("\"ticks\" is missing")
	}
	nodes, err := list.Array()
	if err != nil {
		return nil, err
	}
	ticks := make([]engine.Tick, len(nodes))
	symbols := map[string]bool{}
	for i, node := range nodes {
		if ticks[i], err = parseTick(node); err != nil {
			return nil, err
		}
		if symbols[ticks[i].Symbol] = true; len(symbols) > maxSymbols {
			return nil, list.Errorf("has more than %d different symbols; split the request", maxSymbols)
		}
	}
	return ticks, nil
}

func parseTick(n decode.Node) (engine.Tick, error) {
	var t engine.Tick
	members, err := n.Object("symbol", "price", "timestamp")
	if err != nil {
		return t, err
	}
	for _, name := range []string{"symbol", "price", "timestamp"} {
		if _, ok := members[name]; !ok {
			return t, n.Errorf("%q is missing; a tick needs \"symbol\", \"price\" and \"timestamp\"", name)
		}
	}
	if t.Symbol, err = rule.ParseSymbol(members["symbol"]); err != nil {
		return t, err
	}
	if !rule.IsEval(t.Symbol) {
		return t, members["symbol"].Errorf("%q must start with \"EVAL:\"; other symbols get their prices from the live stream", t.Symbol)
	}
	if t.Price, err = members["price"].Number(); err != nil {
		return t, err
	}
	text, err := members["timestamp"].Text()
	if err != nil {
		return t, err
	}
	if t.At, err = timefmt.Parse(text); err != nil {
		return t, members["timestamp"].Errorf("%v", err)
	}
	return t, nil
}
