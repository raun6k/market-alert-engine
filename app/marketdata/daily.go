package marketdata

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // the server may have no time zone database

	"alertengine/app/indicator"
)

const (
	dateLayout = "2006-01-02"
	// A candle is final shortly after its session ends.
	exchangeGrace = 15 * time.Minute
	utcGrace      = 2 * time.Minute
	usClose       = 16 * time.Hour
	// noDataRetry is how long an answer of "no data" is believed.
	noDataRetry = 6 * time.Hour
)

// sizes are the history lengths the engine requests. Few sizes mean that rules
// with different periods share the same cached response.
var sizes = []int{600, 2600, 5000}

// Point is the value of a daily series on one date.
type Point struct {
	Date  string
	Value float64
}

// Series is a daily series, oldest first, with closed candles only.
type Series struct {
	Points []Point
	// NextCheck is when a newer candle can be expected.
	NextCheck time.Time
}

type meta struct {
	Type     string `json:"type"`
	Timezone string `json:"exchange_timezone"`
}

// calendar knows when the daily candles of a symbol close.
type calendar struct {
	zone     *time.Location
	close    time.Duration // after midnight, including the grace period
	weekdays bool
}

func (m meta) calendar() calendar {
	zone, err := time.LoadLocation(m.Timezone)
	if m.Timezone == "" || err != nil || strings.HasSuffix(m.Type, " Currency") {
		return calendar{zone: time.UTC, close: 24*time.Hour + utcGrace}
	}
	if m.Timezone == "America/New_York" {
		return calendar{zone: zone, close: usClose + exchangeGrace, weekdays: true}
	}
	// The session of other exchanges is not known here, but it has ended by
	// the end of the local day.
	return calendar{zone: zone, close: 24*time.Hour + exchangeGrace}
}

// closedAt returns when the candle of a day is final.
func (c calendar) closedAt(day time.Time) time.Time {
	seconds := int(c.close / time.Second)
	return time.Date(day.Year(), day.Month(), day.Day(), 0, 0, seconds, 0, c.zone)
}

func (c calendar) trades(day time.Time) bool {
	return !c.weekdays || day.Weekday() != time.Saturday && day.Weekday() != time.Sunday
}

// lastClosed returns the latest day whose candle is final at t.
func (c calendar) lastClosed(t time.Time) time.Time {
	day := t.In(c.zone)
	for !c.trades(day) || c.closedAt(day).After(t) {
		day = day.AddDate(0, 0, -1)
	}
	return day
}

// nextCheck returns when to fetch again a series that was fetched at t. If the
// latest candle is late, or the day was a holiday, it waits as long again as
// has passed since the close.
func (c calendar) nextCheck(t time.Time, newest string) time.Time {
	expected := c.lastClosed(t)
	if newest < expected.Format(dateLayout) {
		return t.Add(max(time.Minute, t.Sub(c.closedAt(expected))))
	}
	next := expected.AddDate(0, 0, 1)
	for !c.trades(next) {
		next = next.AddDate(0, 0, 1)
	}
	return c.closedAt(next)
}

// Closes returns at least n daily closes, if the symbol has that many.
func (s *Service) Closes(ctx context.Context, symbol string, n int, p *Priority) (Series, error) {
	return s.daily(ctx, "time_series", symbol, "close", nil, n, p)
}

// Indicator returns an indicator as computed by the API, for indicators that
// the engine does not compute itself.
func (s *Service) Indicator(ctx context.Context, symbol string, spec *indicator.Spec, n int, p *Priority) (Series, error) {
	return s.daily(ctx, spec.Name, symbol, spec.Output, spec.Args, n, p)
}

func (s *Service) daily(ctx context.Context, endpoint, symbol, output string, args indicator.Args, n int, p *Priority) (Series, error) {
	size := sizes[len(sizes)-1]
	if i := slices.IndexFunc(sizes, func(size int) bool { return size > n }); i >= 0 { // one more for the open candle
		size = sizes[i]
	}
	query := url.Values{"interval": {indicator.Daily}, "outputsize": {strconv.Itoa(size)}, "order": {"asc"}}
	for name, value := range args {
		query.Set(name, value)
	}
	e, err := s.cache.get(ctx, endpoint, symbol, query, p, func(e entry) bool {
		series, err := parseDaily(e, output)
		return err == nil && time.Now().Before(series.NextCheck)
	})
	if err != nil {
		return Series{}, err
	}
	series, err := parseDaily(e, output)
	if err != nil {
		return Series{}, fmt.Errorf("decode %s of %s: %w", endpoint, symbol, err)
	}
	return series, nil
}

// parseDaily keeps the candles that were final when the response was fetched.
// A candle that was open then has a provisional close, however old it is now.
func parseDaily(e entry, output string) (Series, error) {
	if len(e.body) == 0 {
		return Series{NextCheck: e.fetchedAt.Add(noDataRetry)}, nil
	}
	var response struct {
		Meta   meta             `json:"meta"`
		Values []jsontext.Value `json:"values"`
	}
	if err := json.Unmarshal(e.body, &response); err != nil {
		return Series{}, err
	}
	cal := response.Meta.calendar()
	final := cal.lastClosed(e.fetchedAt).Format(dateLayout)
	series := Series{Points: make([]Point, 0, len(response.Values))}
	for _, raw := range response.Values {
		if output == "" {
			output = firstLine(raw)
		}
		var row map[string]string
		if err := json.Unmarshal(raw, &row, jsonLenient); err != nil {
			return Series{}, err
		}
		date, _, _ := strings.Cut(row["datetime"], " ")
		value, err := strconv.ParseFloat(row[output], 64)
		if err != nil || date == "" || date > final {
			continue
		}
		series.Points = append(series.Points, Point{date, value})
	}
	slices.SortFunc(series.Points, func(a, b Point) int { return strings.Compare(a.Date, b.Date) })
	newest := ""
	if len(series.Points) > 0 {
		newest = series.Points[len(series.Points)-1].Date
	}
	series.NextCheck = cal.nextCheck(e.fetchedAt, newest)
	return series, nil
}

// jsonLenient accepts numbers where the API usually sends strings.
var jsonLenient = json.WithUnmarshalers(json.UnmarshalFromFunc(func(dec *jsontext.Decoder, s *string) error {
	tok, err := dec.ReadToken()
	if err != nil {
		return err
	}
	if tok.Kind() != 'n' {
		*s = tok.String()
	}
	return nil
}))

// firstLine returns the first output line of an indicator response, which is
// the default when a rule names none.
func firstLine(row jsontext.Value) string {
	dec := jsontext.NewDecoder(bytes.NewReader(row))
	if _, err := dec.ReadToken(); err != nil {
		return ""
	}
	for dec.PeekKind() == '"' {
		key, err := dec.ReadToken()
		if err != nil {
			return ""
		}
		if name := key.String(); name != "datetime" {
			return name
		}
		if err := dec.SkipValue(); err != nil {
			return ""
		}
	}
	return ""
}
