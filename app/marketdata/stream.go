package marketdata

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/coder/websocket"

	"alertengine/app/engine"
)

const (
	dialTimeout    = 10 * time.Second
	writeTimeout   = 5 * time.Second
	heartbeatEvery = 10 * time.Second
	// silenceLimit ends a connection on which not even heartbeats are
	// answered. Ticks do not count alone, because markets can be quiet.
	silenceLimit = 25 * time.Second
	maxBackoff   = 5 * time.Second
	// The provider accepts 100 events a minute. One round of changes is at
	// most two events, so this leaves room for heartbeats.
	subscribeEvery = 1500 * time.Millisecond
	// confirmLimit is how long to wait for an answer to a subscription.
	confirmLimit  = 15 * time.Second
	retryRejected = 5 * time.Minute
	maxPerEvent   = 500
	queueSize     = 8192
	maxBatch      = 256
)

// Sink receives live ticks and says which symbols it wants.
type Sink interface {
	ProcessLive([]engine.Tick)
	Wanted() []string
	Changed() <-chan struct{}
	Reconnected(down, up time.Time)
}

// Stream keeps one WebSocket connection open and subscribed to the symbols
// the engine wants.
type Stream struct {
	HTTP *http.Client
	URL  string
	Key  string
	Sink Sink
}

// Run reconnects until ctx ends.
func (s *Stream) Run(ctx context.Context) {
	down := time.Time{} // when the last connection ended; zero before the first
	backoff := time.Duration(0)
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff/2 + rand.N(backoff/2+1)):
		}
		started := time.Now()
		heard, err := s.connect(ctx, down)
		if ctx.Err() != nil {
			return
		}
		if !heard.IsZero() {
			down = heard
		}
		if time.Since(started) > time.Minute {
			backoff = 0
		}
		backoff = min(maxBackoff, max(250*time.Millisecond, 2*backoff))
		slog.Warn("stream disconnected", "err", err, "retry_within", backoff)
	}
}

// connect runs one connection until it fails. It returns the time of the last
// message, or zero if there was none. When it returns, the connection's reader
// has stopped and every tick it read has been processed, so ticks of two
// connections never mix.
func (s *Stream) connect(ctx context.Context, down time.Time) (time.Time, error) {
	dialCtx, cancelDial := context.WithTimeout(ctx, dialTimeout)
	defer cancelDial()
	conn, resp, err := websocket.Dial(dialCtx, s.URL, &websocket.DialOptions{
		HTTPClient: s.HTTP, HTTPHeader: http.Header{"X-TD-APIKEY": {s.Key}},
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("dial stream: %w%s", err, refusal(resp))
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(4 << 20)
	slog.Info("stream connected")
	if !down.IsZero() {
		s.Sink.Reconnected(down, time.Now())
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	messages := make(chan []byte, queueSize)
	go func() {
		defer close(messages)
		for {
			_, data, err := conn.Read(ctx)
			if err != nil {
				cancel(fmt.Errorf("read stream: %w", err))
				return
			}
			messages <- data // blocks when full: a dropped tick could hide a crossing
		}
	}()

	c := &connection{stream: s, conn: conn, subs: newSubscriptions(), heard: time.Now()}
	err = c.serve(ctx, messages)
	cancel(err)
	_ = conn.CloseNow() // stops the reader
	for data := range messages {
		c.receive(data)
	}
	c.flush()
	return c.heard, err
}

// refusal returns the reason the server gave instead of a WebSocket, such as
// an invalid key. It arrives as an ordinary response.
func refusal(resp *http.Response) string {
	var reason Error
	if resp == nil || resp.Body == nil || json.UnmarshalRead(resp.Body, &reason) != nil {
		return ""
	}
	return ": " + reason.Message
}

type connection struct {
	stream *Stream
	conn   *websocket.Conn
	subs   *subscriptions
	heard  time.Time
	batch  []engine.Tick
}

func (c *connection) serve(ctx context.Context, messages <-chan []byte) error {
	heartbeat := time.NewTicker(heartbeatEvery)
	defer heartbeat.Stop()
	update := time.NewTicker(subscribeEvery)
	defer update.Stop()
	changed := c.stream.Sink.Changed()
	if err := c.update(ctx); err != nil {
		return err
	}
	updated, dirty := time.Now(), false
	for {
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case data, ok := <-messages:
			if !ok {
				return context.Cause(ctx)
			}
			c.receive(data)
			c.drain(messages)
			c.flush()
		case <-heartbeat.C:
			if silence := time.Since(c.heard); silence > silenceLimit {
				return fmt.Errorf("no answer from the stream for %s", silence.Round(time.Second))
			}
			if err := c.send(ctx, map[string]any{"action": "heartbeat"}); err != nil {
				return err
			}
		case <-changed:
			dirty = true
			if time.Since(updated) < subscribeEvery {
				continue // the ticker picks it up
			}
			if err := c.update(ctx); err != nil {
				return err
			}
			updated, dirty = time.Now(), false
		case <-update.C:
			if !dirty && !c.subs.overdue(time.Now()) {
				continue
			}
			if err := c.update(ctx); err != nil {
				return err
			}
			updated, dirty = time.Now(), false
		}
	}
}

// drain collects the messages already waiting, so that a burst of ticks is
// processed, and its alerts are saved, together.
func (c *connection) drain(messages <-chan []byte) {
	for len(c.batch) < maxBatch {
		select {
		case data, ok := <-messages:
			if !ok {
				return
			}
			c.receive(data)
		default:
			return
		}
	}
}

func (c *connection) flush() {
	if len(c.batch) > 0 {
		c.stream.Sink.ProcessLive(c.batch)
		c.batch = c.batch[:0]
	}
}

// update brings the subscriptions in line with what the engine wants.
func (c *connection) update(ctx context.Context) error {
	add, remove := c.subs.diff(c.stream.Sink.Wanted(), time.Now())
	var errs []error
	for action, symbols := range map[string][]string{"subscribe": add, "unsubscribe": remove} {
		if len(symbols) == 0 {
			continue
		}
		slog.Info("stream "+action, "symbols", len(symbols))
		errs = append(errs, c.send(ctx, map[string]any{
			"action": action, "params": map[string]string{"symbols": strings.Join(symbols, ",")},
		}))
	}
	return errors.Join(errs...)
}

func (c *connection) send(ctx context.Context, event any) error {
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("encode stream event: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	if err := c.conn.Write(ctx, websocket.MessageText, data); err != nil {
		return fmt.Errorf("write to stream: %w", err)
	}
	return nil
}

type message struct {
	Event     string         `json:"event"`
	Status    string         `json:"status"`
	Symbol    string         `json:"symbol"`
	Exchange  string         `json:"exchange"`
	Price     float64        `json:"price"`
	Timestamp float64        `json:"timestamp"`
	Success   []instrument   `json:"success"`
	Fails     jsontext.Value `json:"fails"`
	Messages  jsontext.Value `json:"messages"`
}

type instrument struct {
	Symbol   string `json:"symbol"`
	Exchange string `json:"exchange"`
}

func (c *connection) receive(data []byte) {
	c.heard = time.Now()
	var m message
	if err := json.Unmarshal(data, &m); err != nil {
		slog.Warn("unreadable stream message", "err", err)
		return
	}
	switch m.Event {
	case "price":
		at := int64(m.Timestamp * 1000) // whole seconds today; milliseconds would survive
		for _, name := range c.subs.names(m.Symbol, m.Exchange) {
			c.batch = append(c.batch, engine.Tick{Symbol: name, Price: m.Price, At: at * int64(time.Millisecond)})
		}
	case "subscribe-status":
		for _, i := range m.Success {
			c.subs.confirm(i)
		}
		if rejected := c.subs.reject(failedSymbols(m.Fails), time.Now()); len(rejected) > 0 {
			slog.Warn("stream rejected symbols", "symbols", rejected)
		}
	default: // heartbeats and answers to unsubscribing need no action
		if m.Status == "error" {
			slog.Warn("stream error", "event", m.Event, "messages", string(m.Messages))
		}
	}
}

// failedSymbols reads the "fails" list, whose items are objects or strings.
func failedSymbols(raw jsontext.Value) []instrument {
	var objects []instrument
	if json.Unmarshal(raw, &objects) == nil {
		return objects
	}
	var names []string
	if json.Unmarshal(raw, &names) != nil {
		return nil
	}
	for _, name := range names {
		objects = append(objects, instrument{Symbol: name})
	}
	return objects
}

// subscriptions tracks what one connection is subscribed to. A rule may name a
// listing, such as RY:TSX, which the stream reports as RY with an exchange.
type subscriptions struct {
	active map[string]*subscription
	more   bool // the last diff did not fit into one event
}

type subscription struct {
	confirmed bool
	exchange  string
	sentAt    time.Time
	retryAt   time.Time // set when rejected
}

func newSubscriptions() *subscriptions {
	return &subscriptions{active: map[string]*subscription{}}
}

// diff returns what to subscribe to and unsubscribe from, and assumes that the
// caller sends it.
func (s *subscriptions) diff(wanted []string, now time.Time) (add, remove []string) {
	s.more = false
	for _, name := range wanted {
		sub, ok := s.active[name]
		if ok && !sub.due(now) {
			continue
		}
		if len(add) == maxPerEvent {
			s.more = true
			break
		}
		s.active[name] = &subscription{sentAt: now}
		add = append(add, name)
	}
	for name := range s.active {
		if _, ok := slices.BinarySearch(wanted, name); !ok {
			delete(s.active, name)
			remove = append(remove, name)
		}
	}
	return add, remove
}

func (s *subscription) due(now time.Time) bool {
	if !s.retryAt.IsZero() {
		return now.After(s.retryAt)
	}
	return !s.confirmed && now.Sub(s.sentAt) > confirmLimit
}

func (s *subscriptions) overdue(now time.Time) bool {
	if s.more {
		return true
	}
	for _, sub := range s.active {
		if sub.due(now) {
			return true
		}
	}
	return false
}

// find returns the subscription for a listing: the one that names its exchange
// or else the one that names only the symbol.
func (s *subscriptions) find(i instrument) *subscription {
	if sub, ok := s.active[i.Symbol+":"+i.Exchange]; ok {
		return sub
	}
	return s.active[i.Symbol]
}

func (s *subscriptions) confirm(i instrument) {
	if sub := s.find(i); sub != nil {
		sub.confirmed, sub.exchange, sub.retryAt = true, i.Exchange, time.Time{}
	}
}

func (s *subscriptions) reject(failed []instrument, now time.Time) []string {
	var names []string
	for _, i := range failed {
		if sub := s.find(i); sub != nil {
			sub.retryAt = now.Add(retryRejected)
			names = append(names, i.Symbol)
		}
	}
	return names
}

// names returns the subscribed names that a tick belongs to. A listing of its
// own takes the tick away from the plain symbol only if that one is known to
// trade elsewhere.
func (s *subscriptions) names(symbol, exchange string) []string {
	var names []string
	listing := symbol + ":" + exchange
	_, listed := s.active[listing]
	if listed {
		names = append(names, listing)
	}
	if plain, ok := s.active[symbol]; ok && (!listed || plain.exchange == exchange) {
		names = append(names, symbol)
	}
	return names
}
