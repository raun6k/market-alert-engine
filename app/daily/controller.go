package daily

import (
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"alertengine/app/rule"
	"alertengine/platform/fault"
	"alertengine/platform/httpserver"
)

const (
	defaultDays = 30
	maxDays     = 1000
)

// Controller serves backtests.
type Controller struct {
	Rules *rule.Repository
	Data  Data
}

type firingJSON struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

// Register adds the routes.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/rules/:rule_id/backtest", c.backtest)
}

func (c *Controller) backtest(g *gin.Context) {
	days := defaultDays
	if text, ok := g.GetQuery("days"); ok {
		var err error
		if days, err = strconv.Atoi(text); err != nil || days < 1 || days > maxDays {
			_ = g.Error(fault.Invalidf("days: must be a whole number from 1 to %d, got %q", maxDays, text))
			return
		}
	}
	ctx := g.Request.Context()
	r, err := c.Rules.Get(ctx, g.Param("user_id"), g.Param("rule_id"))
	if err != nil {
		_ = g.Error(err)
		return
	}
	firings, err := Backtest(ctx, c.Data, r, days)
	if err != nil {
		_ = g.Error(err)
		return
	}
	out := make([]firingJSON, len(firings))
	for i, f := range firings {
		out[i] = firingJSON{f.Symbol, f.Date, f.Values}
	}
	httpserver.JSON(g, http.StatusOK, map[string]any{"alerts": out})
}
