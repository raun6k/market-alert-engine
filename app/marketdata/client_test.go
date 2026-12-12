package marketdata

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"alertengine/app/rule"
	"alertengine/platform/sqlite"
)

// newTestService returns a service for a fake API with a fresh database.
func newTestService(t *testing.T, limiter *Limiter, handler http.HandlerFunc) *Service {
	t.Helper()
	db, err := sqlite.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	server := httptest.NewTestServer(t, handler)
	client := &Client{HTTP: server.Client(), BaseURL: server.URL, Key: "key", Limiter: limiter}
	return NewService(t.Context(), client, db)
}

func TestLimiterStaysWithinEveryMinute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLimiter(610)
		var mu sync.Mutex
		perMinute := map[int64]int{}
		var wg sync.WaitGroup
		for range 2000 {
			wg.Go(func() {
				if err := l.Acquire(t.Context(), 1, Background()); err != nil {
					t.Error(err)
				}
				mu.Lock()
				defer mu.Unlock()
				perMinute[time.Now().Unix()/60]++
			})
		}
		// A user who comes later does not wait behind the background work.
		time.Sleep(time.Second)
		before := time.Now()
		if err := l.Acquire(t.Context(), 1, User()); err != nil || time.Since(before) > 0 {
			t.Errorf("user waited %s: %v", time.Since(before), err)
		}
		wg.Wait()
		for minute, used := range perMinute {
			if used > 510 {
				t.Errorf("minute %d: background work used %d credits", minute, used)
			}
		}
		if len(perMinute) != 4 {
			t.Errorf("2000 credits took %d minutes, want 4", len(perMinute))
		}
	})
}

func TestLimiterRejectsImpossibleCost(t *testing.T) {
	if err := NewLimiter(610).Acquire(t.Context(), 601, User()); err == nil {
		t.Error("a call above the whole budget must fail, not wait forever")
	}
}

func TestRaisedPriorityStopsWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := NewLimiter(610)
		l.Observe(550) // nothing left for background work
		p := Background()
		start := time.Now()
		time.AfterFunc(time.Second, p.Raise)
		if err := l.Acquire(t.Context(), 1, p); err != nil || time.Since(start) != time.Second {
			t.Errorf("waited %s: %v", time.Since(start), err)
		}
	})
}

func TestWaitsForNextMinuteAfter429(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls []time.Time
		server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls = append(calls, time.Now())
			if len(calls) == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = fmt.Fprint(w, `{"code": 429, "message": "out of credits", "status": "error"}`)
				return
			}
			_, _ = fmt.Fprint(w, `{"status": "ok"}`)
		}))
		time.Sleep(20 * time.Second) // somewhere inside a minute
		c := &Client{HTTP: server.Client(), BaseURL: server.URL, Limiter: NewLimiter(610)}
		if _, err := c.Get(t.Context(), "quote", nil, User()); err != nil {
			t.Fatal(err)
		}
		if len(calls) != 2 {
			t.Fatalf("%d calls, want exactly one retry", len(calls))
		}
		if next := calls[0].Truncate(time.Minute).Add(time.Minute); calls[1].Before(next) || calls[1].After(next.Add(time.Second)) {
			t.Errorf("retried at %s, want just after %s", calls[1], next)
		}
	})
}

func TestErrorWithStatus200(t *testing.T) {
	s := newTestService(t, NewLimiter(610), func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"code": 404, "message": "not found", "status": "error"}`)
	})
	_, err := s.client.Get(t.Context(), "quote", nil, User())
	if !NoData(err) {
		t.Errorf("got %v", err)
	}
}

func TestConcurrentRequestsShareOneCall(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	s := newTestService(t, NewLimiter(610), func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		<-release
		_, _ = fmt.Fprint(w, `{"statistics": {"pe": 12.5}}`)
	})
	field := rule.Field{Endpoint: "statistics", Path: []string{"statistics", "pe"}}
	impatient, giveUp := context.WithCancel(t.Context())
	first := make(chan error)
	go func() {
		_, err := s.Field(impatient, "AAPL", field, User())
		first <- err
	}()
	for calls.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	var wg sync.WaitGroup
	for range 500 {
		wg.Go(func() {
			if v, err := s.Field(t.Context(), "AAPL", field, User()); err != nil || v != rule.Of(12.5) {
				t.Errorf("got %v, %v", v, err)
			}
		})
	}
	giveUp() // the first caller leaves; the others still get their data
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Errorf("first caller got %v", err)
	}
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Errorf("%d upstream calls, want 1", calls.Load())
	}
}

func TestField(t *testing.T) {
	calls := 0
	s := newTestService(t, NewLimiter(610), func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.Query().Get("symbol") == "SPY" {
			_, _ = fmt.Fprint(w, `{"code": 404, "message": "no earnings", "status": "error"}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"earnings": [{"eps": null, "time": "x"}, {"eps": 2.1}]}`)
	})
	tests := []struct {
		symbol string
		path   []string
		want   rule.Value
	}{
		{"AAPL", []string{"earnings", "1", "eps"}, rule.Of(2.1)},
		{"AAPL", []string{"earnings", "0", "eps"}, rule.Value{}},
		{"AAPL", []string{"earnings", "0", "time"}, rule.Value{}},
		{"AAPL", []string{"earnings", "2", "eps"}, rule.Value{}},
		{"AAPL", []string{"earnings", "-1", "eps"}, rule.Value{}},
		{"AAPL", []string{"earnings", "eps"}, rule.Value{}},
		{"AAPL", []string{"nope", "eps"}, rule.Value{}},
		{"SPY", []string{"earnings", "0", "eps"}, rule.Value{}},
		{"SPY", []string{"earnings", "0", "eps"}, rule.Value{}},
	}
	for _, test := range tests {
		got, err := s.Field(t.Context(), test.symbol, rule.Field{Endpoint: "earnings", Path: test.path}, User())
		if err != nil || got != test.want {
			t.Errorf("%s %v: got %v, %v", test.symbol, test.path, got, err)
		}
	}
	if calls != 2 {
		t.Errorf("%d calls, want one per symbol, also when there is no data", calls)
	}
}

func TestDailyKeepsOnlyClosedCandles(t *testing.T) {
	newYork := meta{Type: "Common Stock", Timezone: "America/New_York"}
	crypto := meta{Type: "Digital Currency"}
	tests := []struct {
		name          string
		meta          meta
		fetched, last string
	}{
		{"during the session", newYork, "2026-12-11T20:30:00Z", "2026-12-10"},
		{"just after the close", newYork, "2026-12-11T21:05:00Z", "2026-12-10"},
		{"after the grace period", newYork, "2026-12-11T21:20:00Z", "2026-12-11"},
		{"on Saturday", newYork, "2026-12-12T12:00:00Z", "2026-12-11"},
		{"on Monday before the open", newYork, "2026-12-14T12:00:00Z", "2026-12-11"},
		{"crypto during the day", crypto, "2026-12-12T12:00:00Z", "2026-12-11"},
		{"crypto right after midnight", crypto, "2026-12-12T00:01:00Z", "2026-12-10"},
		{"crypto on Sunday", crypto, "2026-12-13T00:05:00Z", "2026-12-12"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fetched, err := time.Parse(time.RFC3339, test.fetched)
			if err != nil {
				t.Fatal(err)
			}
			body := fmt.Sprintf(`{"meta": {"type": %q, "exchange_timezone": %q}, "values": [`, test.meta.Type, test.meta.Timezone)
			for day := 8; day <= 14; day++ {
				body += fmt.Sprintf(`{"datetime": "2026-12-%02d", "close": "%d"},`, day, day)
			}
			body = body[:len(body)-1] + `]}`
			series, err := parseDaily(entry{[]byte(body), fetched}, "close")
			if err != nil {
				t.Fatal(err)
			}
			if got := series.Points[len(series.Points)-1].Date; got != test.last {
				t.Errorf("last closed candle %s, want %s", got, test.last)
			}
			if !series.NextCheck.After(fetched) {
				t.Errorf("next check %s is not after %s", series.NextCheck, fetched)
			}
		})
	}
}

func TestDailyFirstLineIsTheDefault(t *testing.T) {
	body := `{"meta": {}, "values": [{"datetime": "2026-12-10", "slow_k": "1", "slow_d": "2"}]}`
	e := entry{[]byte(body), time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)}
	for output, want := range map[string]float64{"": 1, "slow_k": 1, "slow_d": 2} {
		series, err := parseDaily(e, output)
		if err != nil || len(series.Points) != 1 || series.Points[0].Value != want {
			t.Errorf("output %q: got %v, %v", output, series.Points, err)
		}
	}
}
