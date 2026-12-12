package marketdata

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"

	"alertengine/app/engine"
)

// recorder is a Sink that remembers what it got.
type recorder struct {
	mu         sync.Mutex
	wanted     []string
	ticks      []engine.Tick
	reconnects int
	changed    chan struct{}
}

func (r *recorder) ProcessLive(ticks []engine.Tick) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ticks = append(r.ticks, ticks...)
}

func (r *recorder) Wanted() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.wanted)
}

func (r *recorder) Changed() <-chan struct{} { return r.changed }

func (r *recorder) Reconnected(_, _ time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconnects++
}

func (r *recorder) want(symbols ...string) {
	r.mu.Lock()
	r.wanted = symbols
	r.mu.Unlock()
	select {
	case r.changed <- struct{}{}:
	default:
	}
}

type clientEvent struct {
	Action string `json:"action"`
	Params struct {
		Symbols string `json:"symbols"`
	} `json:"params"`
}

// startStream connects a stream to a fake server that calls serve for every
// connection.
func startStream(t *testing.T, sink *recorder, serve func(n int, conn *websocket.Conn)) {
	connections := 0
	server := httptest.NewTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Error(err)
			return
		}
		defer func() { _ = conn.CloseNow() }()
		connections++
		serve(connections, conn)
	}))
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&Stream{HTTP: server.Client(), URL: server.URL, Key: "key", Sink: sink}).Run(ctx)
	}()
	t.Cleanup(func() { cancel(); <-done })
}

func read(ctx context.Context, conn *websocket.Conn) (clientEvent, error) {
	var event clientEvent
	_, data, err := conn.Read(ctx)
	if err != nil {
		return event, err
	}
	return event, json.Unmarshal(data, &event)
}

func write(ctx context.Context, conn *websocket.Conn, format string, args ...any) {
	_ = conn.Write(ctx, websocket.MessageText, fmt.Appendf(nil, format, args...))
}

func TestStreamReconnectsAndResubscribes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		sink := &recorder{wanted: []string{"BTC/USD", "EUR/USD"}, changed: make(chan struct{}, 1)}
		startStream(t, sink, func(n int, conn *websocket.Conn) {
			event, err := read(ctx, conn)
			if err != nil || event.Action != "subscribe" || event.Params.Symbols != "BTC/USD,EUR/USD" {
				t.Errorf("connection %d: first event %+v, %v", n, event, err)
			}
			write(ctx, conn, `{"event": "subscribe-status", "status": "ok", "success": [{"symbol": "BTC/USD"}, {"symbol": "EUR/USD"}], "fails": null}`)
			write(ctx, conn, `{"event": "price", "symbol": "BTC/USD", "price": %d, "timestamp": 1765540000}`, n)
			if n == 1 {
				return // drops the connection
			}
			for {
				if _, err := read(ctx, conn); err != nil {
					return
				}
				write(ctx, conn, `{"event": "heartbeat", "status": "ok"}`)
			}
		})
		time.Sleep(2 * time.Minute) // quiet, but heartbeats are answered
		sink.mu.Lock()
		defer sink.mu.Unlock()
		want := []engine.Tick{{Symbol: "BTC/USD", Price: 1, At: 1765540000e9}, {Symbol: "BTC/USD", Price: 2, At: 1765540000e9}}
		if !slices.Equal(sink.ticks, want) || sink.reconnects != 1 {
			t.Errorf("got %v after %d reconnects, want %v after 1", sink.ticks, sink.reconnects, want)
		}
	})
}

func TestStreamLeavesSilentConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sink := &recorder{wanted: []string{"BTC/USD"}, changed: make(chan struct{}, 1)}
		second := make(chan time.Time, 10)
		start := time.Now()
		startStream(t, sink, func(_ int, conn *websocket.Conn) {
			second <- time.Now()
			for {
				if _, err := read(t.Context(), conn); err != nil {
					return
				}
			}
		})
		<-second
		if at := <-second; at.Sub(start) > 40*time.Second {
			t.Errorf("reconnected only after %s", at.Sub(start))
		}
	})
}

func TestStreamFollowsRuleChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sink := &recorder{changed: make(chan struct{}, 1)}
		var mu sync.Mutex
		var events []string
		startStream(t, sink, func(_ int, conn *websocket.Conn) {
			for {
				event, err := read(t.Context(), conn)
				if err != nil {
					return
				}
				if event.Action == "heartbeat" {
					write(t.Context(), conn, `{"event": "heartbeat"}`)
					continue
				}
				mu.Lock()
				events = append(events, event.Action+" "+event.Params.Symbols)
				mu.Unlock()
				if event.Action == "subscribe" {
					var ok []string
					for s := range strings.SplitSeq(event.Params.Symbols, ",") {
						ok = append(ok, fmt.Sprintf(`{"symbol": %q}`, s))
					}
					write(t.Context(), conn, `{"event": "subscribe-status", "success": [%s]}`, strings.Join(ok, ","))
				}
			}
		})
		time.Sleep(3 * time.Second)
		sink.want("BTC/USD")
		time.Sleep(3 * time.Second)
		sink.want() // deleted and created again at once: nothing to do
		sink.want("BTC/USD")
		time.Sleep(3 * time.Second)
		sink.want("ETH/USD")
		time.Sleep(time.Minute)
		mu.Lock()
		defer mu.Unlock()
		slices.Sort(events)
		if want := []string{"subscribe BTC/USD", "subscribe ETH/USD", "unsubscribe BTC/USD"}; !slices.Equal(events, want) {
			t.Errorf("got %v, want %v", events, want)
		}
	})
}

func TestSubscriptionsRouteListings(t *testing.T) {
	s := newSubscriptions()
	now := time.Now()
	wanted := []string{"BTC/USD", "RY", "RY:TSX"}
	if add, _ := s.diff(wanted, now); !slices.Equal(add, wanted) {
		t.Fatalf("add %v", add)
	}
	s.confirm(instrument{"RY", "NYSE"})
	s.confirm(instrument{"RY", "TSX"})
	s.confirm(instrument{"BTC/USD", "Binance"})
	tests := []struct {
		symbol, exchange string
		want             []string
	}{
		{"RY", "NYSE", []string{"RY"}},
		{"RY", "TSX", []string{"RY:TSX"}},
		{"BTC/USD", "Coinbase Pro", []string{"BTC/USD"}}, // crypto ticks come from many exchanges
		{"AAPL", "NASDAQ", nil},
	}
	for _, test := range tests {
		if got := s.names(test.symbol, test.exchange); !slices.Equal(got, test.want) {
			t.Errorf("%s on %s: got %v, want %v", test.symbol, test.exchange, got, test.want)
		}
	}
}

func TestSubscriptionsRetry(t *testing.T) {
	s := newSubscriptions()
	now := time.Now()
	s.diff([]string{"A", "B"}, now)
	s.reject([]instrument{{Symbol: "A"}}, now)
	if s.overdue(now.Add(time.Second)) {
		t.Error("retries at once")
	}
	if add, _ := s.diff([]string{"A", "B"}, now.Add(confirmLimit+time.Second)); !slices.Equal(add, []string{"B"}) {
		t.Errorf("unanswered: got %v, want B", add)
	}
	s.confirm(instrument{Symbol: "B"})
	if add, _ := s.diff([]string{"A", "B"}, now.Add(retryRejected+time.Second)); !slices.Equal(add, []string{"A"}) {
		t.Errorf("rejected: got %v, want A", add)
	}
}
