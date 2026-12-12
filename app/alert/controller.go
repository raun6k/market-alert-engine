package alert

import (
	"math"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"alertengine/platform/fault"
	"alertengine/platform/httpserver"
	"alertengine/platform/timefmt"
)

// Controller serves GET /users/{user_id}/alerts.
type Controller struct {
	Alerts *Repository
}

type alertJSON struct {
	ID          string             `json:"alert_id"`
	RuleID      string             `json:"rule_id"`
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	DetectedAt  string             `json:"detected_at"`
	Values      map[string]float64 `json:"values"`
}

// Register adds the routes.
func (c *Controller) Register(r gin.IRouter) {
	r.GET("/users/:user_id/alerts", c.list)
}

func (c *Controller) list(g *gin.Context) {
	since := int64(math.MinInt64)
	if text := g.Query("since"); text != "" {
		var err error
		// An unescaped "+" of a UTC offset arrives as a space.
		if since, err = timefmt.Parse(strings.ReplaceAll(text, " ", "+")); err != nil {
			_ = g.Error(fault.Invalidf("since: %v", err))
			return
		}
	}
	alerts, err := c.Alerts.Since(g.Request.Context(), g.Param("user_id"), since)
	if err != nil {
		_ = g.Error(err)
		return
	}
	out := make([]alertJSON, len(alerts))
	for i, a := range alerts {
		out[i] = alertJSON{a.ID, a.RuleID, a.Symbol, timefmt.Format(a.TriggeredAt), timefmt.Format(a.DetectedAt), a.Values}
	}
	httpserver.JSON(g, http.StatusOK, map[string]any{"alerts": out})
}
