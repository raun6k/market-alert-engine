// Package api serves the machine-readable description of the API and the
// health check.
package api

import (
	_ "embed"
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/platform/httpserver"
)

//go:embed openapi.yaml
var document []byte

// Controller serves the endpoints that belong to no domain.
type Controller struct{}

// Register adds the routes.
func (Controller) Register(r gin.IRouter) {
	r.GET("/", func(c *gin.Context) {
		httpserver.JSON(c, http.StatusOK, map[string]string{"name": "alertengine", "openapi": "/openapi.yaml", "health": "/healthz"})
	})
	r.GET("/healthz", func(c *gin.Context) {
		httpserver.JSON(c, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.GET("/openapi.yaml", func(c *gin.Context) {
		c.Data(http.StatusOK, "application/yaml; charset=utf-8", document)
	})
}
