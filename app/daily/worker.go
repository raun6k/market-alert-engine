package daily

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"alertengine/app/alert"
	"alertengine/app/marketdata"
	"alertengine/app/rule"
	"alertengine/platform/sqlite"
)

const (
	workerTick  = 30 * time.Second
	workerCalls = 8
	retryAfter  = time.Minute
	// catchUp is how many missed candles are evaluated after downtime.
	catchUp = 250
)

// Worker evaluates daily rules once for every new closed candle.
type Worker struct {
	DB     *sqlite.DB
	Rules  *rule.Repository
	Alerts *alert.Repository
	Data   Data

	wake chan struct{}
	mu   sync.Mutex
	// next is when to look at a rule and symbol again.
	next map[job]time.Time
}

type job struct{ ruleID, symbol string }

// NewWorker returns a worker that still has to be run.
func NewWorker(db *sqlite.DB, rules *rule.Repository, alerts *alert.Repository, data Data) *Worker {
	return &Worker{DB: db, Rules: rules, Alerts: alerts, Data: data, wake: make(chan struct{}, 1), next: map[job]time.Time{}}
}

// Activate implements rule.Activator. The worker reads rules from the database
// and only has to be woken.
func (w *Worker) Activate(_ *rule.Rule, save func() error) error {
	if err := save(); err != nil {
		return err
	}
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return nil
}

// Deactivate implements rule.Activator. A check under way notices the missing
// rule inside its transaction.
func (w *Worker) Deactivate(_ *rule.Rule, remove func() error) error { return remove() }

// Run checks for new candles until ctx ends.
func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(workerTick)
	defer ticker.Stop()
	for {
		if err := w.pass(ctx); err != nil && ctx.Err() == nil {
			slog.Error("daily rules", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-w.wake:
		}
	}
}

// pass evaluates every rule and symbol that is due. Symbols run in parallel;
// rules on one symbol run in turn and share its cached data.
func (w *Worker) pass(ctx context.Context) error {
	rules, err := w.Rules.OfKind(ctx, rule.Daily)
	if err != nil {
		return err
	}
	progress, err := w.Rules.Progress(ctx, rule.Daily)
	if err != nil {
		return err
	}
	due := map[string][]*rule.Rule{}
	w.mu.Lock()
	next := make(map[job]time.Time, len(w.next))
	for _, r := range rules {
		for _, symbol := range r.Symbols {
			j := job{r.ID, symbol}
			if at, ok := w.next[j]; ok {
				next[j] = at // rebuilding the map forgets deleted rules
			}
			if !time.Now().Before(next[j]) {
				due[symbol] = append(due[symbol], r)
			}
		}
	}
	w.next = next
	w.mu.Unlock()

	slots := make(chan struct{}, workerCalls)
	var wg sync.WaitGroup
	defer wg.Wait()
	for _, symbol := range slices.Sorted(maps.Keys(due)) {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return nil
		}
		wg.Go(func() {
			defer func() { <-slots }()
			for _, r := range due[symbol] {
				next, err := w.check(ctx, r, symbol, progress[r.ID][symbol])
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					slog.Warn("daily rule not evaluated; will retry", "rule", r.ID, "symbol", symbol, "err", err)
					next = time.Now().Add(retryAfter)
				}
				w.mu.Lock()
				w.next[job{r.ID, symbol}] = next
				w.mu.Unlock()
			}
		})
	}
	return nil
}

// check evaluates the candles the rule has not seen yet and returns when to
// look again. If any data cannot be fetched nothing is saved, so the candle is
// evaluated later.
func (w *Worker) check(ctx context.Context, r *rule.Rule, symbol string, p rule.Progress) (next time.Time, err error) {
	defer func() {
		if cause := recover(); cause != nil {
			err = fmt.Errorf("panic: %v", cause)
		}
	}()
	h, err := load(ctx, w.Data, r, symbol, catchUp, marketdata.Background())
	if err != nil {
		return time.Time{}, err
	}
	points := h.closes.Points
	if len(points) == 0 || points[len(points)-1].Date <= p.LastCandle {
		return h.closes.NextCheck, nil
	}
	// A new rule starts with the latest candle. An older one continues after
	// the last candle it saw.
	from := len(points) - 1
	if p.LastCandle != "" {
		for from > 0 && points[from-1].Date > p.LastCandle {
			from--
		}
	}
	firings, firing := h.run(r, symbol, from, p.Firing)
	err = w.save(r, symbol, points[len(points)-1].Date, firings, firing)
	if errors.Is(err, errDeleted) {
		return h.closes.NextCheck, nil
	}
	return h.closes.NextCheck, err
}

var errDeleted = errors.New("rule was deleted")

// save stores the alerts together with the progress, so a crash neither
// repeats nor skips a candle.
func (w *Worker) save(r *rule.Rule, symbol, lastCandle string, firings []Firing, firing bool) error {
	alerts := make([]alert.Alert, len(firings))
	var lastFired sql.NullInt64
	for i, f := range firings {
		date, err := time.Parse(time.DateOnly, f.Date)
		if err != nil {
			return fmt.Errorf("candle date: %w", err)
		}
		lastFired = sql.NullInt64{Int64: date.UnixNano(), Valid: true}
		alerts[i] = alert.Alert{UserID: r.UserID, RuleID: r.ID, Symbol: symbol, TriggeredAt: date.UnixNano(), Values: f.Values}
	}
	return w.DB.Write(func(tx *sql.Tx) error {
		result, err := tx.Exec(`UPDATE rule_symbol_state SET is_firing = ?, last_candle = ?,
			last_triggered_at = coalesce(?, last_triggered_at) WHERE rule_id = ? AND symbol = ?`,
			firing, lastCandle, lastFired, r.ID, symbol)
		if err != nil {
			return fmt.Errorf("save progress: %w", err)
		}
		if n, err := result.RowsAffected(); err != nil || n == 0 {
			return errDeleted
		}
		return w.Alerts.Insert(tx, alerts)
	})
}
