// Package httpserver holds the HTTP concerns shared by all controllers: the
// router, its middleware, JSON encoding and error translation.
package httpserver

import (
	"encoding/json/v2"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/platform/fault"
)

const maxBody = 4 << 20

// Controller adds its routes to the router.
type Controller interface {
	Register(gin.IRouter)
}

// New builds the router with an explicit middleware chain.
func New(controllers ...Controller) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	r := gin.New()
	r.UseRawPath = true // user IDs may contain an escaped slash
	r.HandleMethodNotAllowed = true
	r.Use(logRequests, gin.CustomRecoveryWithWriter(nil, recovered), limitBody, translateErrors)
	r.NoRoute(func(c *gin.Context) {
		JSON(c, http.StatusNotFound, errorBody{"no such endpoint: " + c.Request.Method + " " + c.Request.URL.Path + "; see /openapi.yaml"})
	})
	r.NoMethod(func(c *gin.Context) {
		JSON(c, http.StatusMethodNotAllowed, errorBody{"method " + c.Request.Method + " is not allowed here; see /openapi.yaml"})
	})
	for _, c := range controllers {
		c.Register(r)
	}
	return r
}

// Server wraps the router with timeouts. The write timeout leaves room for a
// backtest that waits for the next minute's API credits.
func Server(addr string, h http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           h,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      150 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
}

type errorBody struct {
	Error string `json:"error"`
}

// JSON writes v with encoding/json/v2, which renders nil slices as [].
func JSON(c *gin.Context, status int, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		slog.Error("encode response", "path", c.Request.URL.Path, "err", err)
		c.AbortWithStatus(http.StatusInternalServerError)
		return
	}
	c.Data(status, "application/json; charset=utf-8", body)
}

// Body reads the request body, up to the size limit.
func Body(c *gin.Context) ([]byte, error) {
	body, err := io.ReadAll(c.Request.Body)
	if tooLarge, ok := errors.AsType[*http.MaxBytesError](err); ok {
		return nil, fault.Invalidf("request body is larger than the limit of %d bytes; split it into smaller requests", tooLarge.Limit)
	}
	if err != nil {
		return nil, fault.Invalidf("request body could not be read; send it again")
	}
	return body, nil
}

func limitBody(c *gin.Context) {
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, maxBody)
	c.Next()
}

// translateErrors turns the last error a handler recorded into a response.
func translateErrors(c *gin.Context) {
	c.Next()
	last := c.Errors.Last()
	if last == nil || c.Writer.Written() {
		return
	}
	status, message := http.StatusInternalServerError, "internal error; the request was not applied"
	if f, ok := errors.AsType[*fault.Error](last.Err); ok {
		message = f.Message
		switch f.Kind {
		case fault.Invalid:
			status = http.StatusBadRequest
		case fault.NotFound:
			status = http.StatusNotFound
		case fault.Unavailable:
			status = http.StatusServiceUnavailable
		}
	} else {
		slog.Error("request failed", "method", c.Request.Method, "path", c.Request.URL.Path, "err", last.Err)
	}
	JSON(c, status, errorBody{message})
}

func recovered(c *gin.Context, cause any) {
	slog.Error("panic in handler", "path", c.Request.URL.Path, "panic", cause)
	JSON(c, http.StatusInternalServerError, errorBody{"internal error; the request was not applied"})
	c.Abort()
}

func logRequests(c *gin.Context) {
	start := time.Now()
	c.Next()
	slog.Debug("request", "method", c.Request.Method, "path", c.Request.URL.Path,
		"status", c.Writer.Status(), "duration", time.Since(start))
}
