package rule

import (
	"encoding/json/jsontext"
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/platform/httpserver"
	"alertengine/platform/timefmt"
)

// Controller serves the rules API.
type Controller struct {
	Service *Service
}

type ruleJSON struct {
	ID        string         `json:"rule_id"`
	Name      string         `json:"name"`
	Symbols   []string       `json:"symbols"`
	Condition jsontext.Value `json:"condition"`
	Kind      Kind           `json:"type"`
	CreatedAt string         `json:"created_at"`
}

// Register adds the routes.
func (c *Controller) Register(r gin.IRouter) {
	r.POST("/users/:user_id/rules", c.create)
	r.GET("/users/:user_id/rules", c.list)
	r.DELETE("/users/:user_id/rules/:rule_id", c.delete)
}

func (c *Controller) create(g *gin.Context) {
	body, err := httpserver.Body(g)
	if err != nil {
		_ = g.Error(err)
		return
	}
	r, err := c.Service.Create(g.Request.Context(), g.Param("user_id"), body)
	if err != nil {
		_ = g.Error(err)
		return
	}
	httpserver.JSON(g, http.StatusCreated, map[string]string{"rule_id": r.ID})
}

func (c *Controller) list(g *gin.Context) {
	rules, err := c.Service.Rules.List(g.Request.Context(), g.Param("user_id"))
	if err != nil {
		_ = g.Error(err)
		return
	}
	out := make([]ruleJSON, len(rules))
	for i, r := range rules {
		out[i] = ruleJSON{r.ID, r.Name, r.Symbols, r.Source, r.Kind, timefmt.Format(r.CreatedAt)}
	}
	httpserver.JSON(g, http.StatusOK, map[string]any{"rules": out})
}

func (c *Controller) delete(g *gin.Context) {
	if err := c.Service.Delete(g.Request.Context(), g.Param("user_id"), g.Param("rule_id")); err != nil {
		_ = g.Error(err)
		return
	}
	g.Status(http.StatusNoContent)
}
