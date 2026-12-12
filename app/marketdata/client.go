// Package marketdata gets prices, candles and fundamentals from Twelve Data
// within its credit limit.
package marketdata

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	callTimeout = 20 * time.Second
	maxAttempts = 4
	maxResponse = 64 << 20
)

// Error is an error the API reported.
type Error struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return fmt.Sprintf("twelve data: %s (code %d)", e.Message, e.Code) }

// NoData reports whether the API answered that the data does not exist, as
// opposed to a failure that may pass.
func NoData(err error) bool {
	e, ok := errors.AsType[*Error](err)
	return ok && (e.Code == http.StatusBadRequest || e.Code == http.StatusNotFound)
}

// Response is a successful response. SentAt is the time of the request: data
// from a candle that closed later may be incomplete.
type Response struct {
	Body   []byte
	SentAt time.Time
}

// Client calls the REST API. Every call goes through the limiter.
type Client struct {
	HTTP    *http.Client
	BaseURL string
	Key     string
	Limiter *Limiter
}

// Get returns a successful response. It waits for credits first
// and starts the timeout of the call itself only then. When the minute's
// credits are used up it waits for the next minute.
func (c *Client) Get(ctx context.Context, endpoint string, query url.Values, p *Priority) (Response, error) {
	var err error
	for range maxAttempts {
		if err = c.Limiter.Acquire(ctx, cost(endpoint), p); err != nil {
			return Response{}, err
		}
		sentAt := time.Now()
		var body []byte
		body, err = c.call(ctx, endpoint, query)
		if err == nil {
			return Response{body, sentAt}, nil
		}
		apiErr, ok := errors.AsType[*Error](err)
		if !ok || apiErr.Code != http.StatusTooManyRequests {
			return Response{SentAt: sentAt}, err
		}
		slog.Warn("api credits used up; waiting for the next minute", "endpoint", endpoint)
		c.Limiter.Exhaust()
	}
	return Response{}, err
}

func (c *Client) call(ctx context.Context, endpoint string, query url.Values) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, callTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/"+endpoint+"?"+query.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("build request for %s: %w", endpoint, err)
	}
	req.Header.Set("Authorization", "apikey "+c.Key) // keeps the key out of URLs and logs
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call %s: %w", endpoint, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if used, err := strconv.Atoi(resp.Header.Get("Api-Credits-Used")); err == nil {
		c.Limiter.Observe(used)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponse))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", endpoint, err)
	}
	// Errors can arrive with status 200, so the body decides.
	var status struct {
		Error
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &status); err != nil && resp.StatusCode == http.StatusOK {
		return nil, fmt.Errorf("decode %s: %w", endpoint, err)
	}
	if status.Status == "error" || resp.StatusCode != http.StatusOK {
		if status.Code == 0 {
			status.Code = resp.StatusCode
		}
		return nil, fmt.Errorf("call %s: %w", endpoint, &status.Error)
	}
	return body, nil
}

// SyncUsage reads the credits already spent in this minute, which includes
// those spent before a restart.
func (c *Client) SyncUsage(ctx context.Context) error {
	resp, err := c.Get(ctx, "api_usage", nil, User())
	if err != nil {
		return err
	}
	var usage struct {
		Current int `json:"current_usage"`
		Limit   int `json:"plan_limit"`
	}
	if err := json.Unmarshal(resp.Body, &usage); err != nil {
		return fmt.Errorf("decode api_usage: %w", err)
	}
	slog.Info("api usage", "used", usage.Current, "plan_limit", usage.Limit)
	c.Limiter.Observe(usage.Current)
	return nil
}
