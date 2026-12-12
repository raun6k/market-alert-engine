package marketdata

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"alertengine/app/engine"
	"alertengine/app/indicator"
	"alertengine/app/rule"
	"alertengine/platform/fault"
	"alertengine/platform/sqlite"
)

const (
	// Fundamentals may be at most a day old. Background work refreshes them
	// well before that, so that a full refresh has time to finish.
	fundamentalsRefresh = 16 * time.Hour
	fundamentalsMaxAge  = 23 * time.Hour

	catalogueMaxAge = 7 * 24 * time.Hour

	symbolCheckTimeout = 5 * time.Second
	maxSymbolChecks    = 5
)

// Service provides market data from the cache or the API.
type Service struct {
	client *Client
	cache  *cache
	known  sync.Map // symbols the API has confirmed
}

// NewService returns a service whose shared requests end with ctx.
func NewService(ctx context.Context, client *Client, db *sqlite.DB) *Service {
	return &Service{client: client, cache: &cache{
		client: client, db: db, flights: flights{ctx: ctx, calls: map[string]*flight{}},
	}}
}

// LoadCatalogue adds the parameters and outputs of the API's indicators.
func (s *Service) LoadCatalogue(ctx context.Context, c *indicator.Catalogue) error {
	e, err := s.cache.get(ctx, "technical_indicators", "", nil, Background(), func(e entry) bool {
		return time.Since(e.fetchedAt) < catalogueMaxAge
	})
	if err != nil {
		return err
	}
	return c.Load(e.body)
}

// Field returns the value at a path in a fundamentals response. The value is
// missing if the symbol has no such data or it is not a number.
func (s *Service) Field(ctx context.Context, symbol string, f rule.Field, p *Priority) (rule.Value, error) {
	maxAge := fundamentalsRefresh
	if p.isUser() {
		maxAge = fundamentalsMaxAge
	}
	e, err := s.cache.get(ctx, f.Endpoint, symbol, nil, p, func(e entry) bool { return time.Since(e.fetchedAt) < maxAge })
	if err != nil || len(e.body) == 0 {
		return rule.Value{}, err
	}
	var node any
	if err := json.Unmarshal(e.body, &node); err != nil {
		return rule.Value{}, fmt.Errorf("decode %s of %s: %w", f.Endpoint, symbol, err)
	}
	for _, key := range f.Path {
		switch n := node.(type) {
		case map[string]any:
			node = n[key]
		case []any:
			i, err := strconv.Atoi(key)
			if err != nil || i < 0 || i >= len(n) {
				return rule.Value{}, nil
			}
			node = n[i]
		default:
			return rule.Value{}, nil
		}
	}
	if number, ok := node.(float64); ok {
		return rule.Of(number), nil
	}
	return rule.Value{}, nil
}

// History returns the latest n candles of a stream interval, oldest first, and
// the time of the request. The last candle may still have been open then.
func (s *Service) History(ctx context.Context, symbol, interval string, n int) ([]engine.Candle, time.Time, error) {
	resp, err := s.client.Get(ctx, "time_series", url.Values{
		"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(min(n+1, 5000))},
		"order": {"asc"}, "timezone": {"UTC"},
	}, Background())
	if err != nil {
		return nil, resp.SentAt, err
	}
	var body struct {
		Values []struct {
			Datetime string  `json:"datetime"`
			Close    float64 `json:"close,string"`
		} `json:"values"`
	}
	if err := json.Unmarshal(resp.Body, &body); err != nil {
		return nil, resp.SentAt, fmt.Errorf("decode history of %s: %w", symbol, err)
	}
	candles := make([]engine.Candle, len(body.Values))
	for i, v := range body.Values {
		start, err := time.Parse(time.DateTime, v.Datetime)
		if err != nil {
			return nil, resp.SentAt, fmt.Errorf("decode history of %s: %w", symbol, err)
		}
		candles[i] = engine.Candle{Start: start.UnixNano(), Close: v.Close}
	}
	return candles, resp.SentAt, nil
}

// Check implements rule.SymbolChecker. It rejects a symbol only when the API
// says it does not exist. When the API cannot answer quickly the symbol is
// accepted, because refusing a valid rule is worse than keeping a useless one.
func (s *Service) Check(ctx context.Context, symbols []string) error {
	ctx, cancel := context.WithTimeout(ctx, symbolCheckTimeout)
	defer cancel()
	checks := 0
	for i, symbol := range symbols {
		if _, ok := s.known.Load(symbol); ok || rule.IsEval(symbol) {
			continue
		}
		if checks++; checks > maxSymbolChecks || !s.client.Limiter.Plentiful() {
			return nil
		}
		_, err := s.client.Get(ctx, "time_series", url.Values{"symbol": {symbol}, "interval": {indicator.Daily}, "outputsize": {"1"}}, User())
		switch {
		case err == nil:
			s.known.Store(symbol, true)
		case NoData(err):
			hint := ""
			if upper := strings.ToUpper(symbol); upper != symbol {
				hint = fmt.Sprintf(", did you mean %q?", upper)
			}
			return fault.Invalidf("symbols[%d]: Twelve Data has no instrument %q%s", i, symbol, hint)
		default:
			slog.Warn("symbol accepted without a check", "symbol", symbol, "err", err)
			return nil
		}
	}
	return nil
}
