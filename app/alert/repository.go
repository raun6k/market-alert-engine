// Package alert stores the alerts raised for each user and serves them.
package alert

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"
	"sync"
	"time"
	"uuid"

	"alertengine/platform/sqlite"
)

// Alert is one firing of a rule on one symbol.
type Alert struct {
	ID          string
	UserID      string
	RuleID      string
	Symbol      string
	TriggeredAt int64
	DetectedAt  int64
	Values      map[string]float64
}

// Repository stores alerts.
type Repository struct {
	db *sqlite.DB

	mu   sync.Mutex
	last int64 // latest detected_at handed out
}

// NewRepository reads the latest detection time, so that detected_at keeps
// increasing even if the clock moved back during a restart.
func NewRepository(db *sqlite.DB) (*Repository, error) {
	r := &Repository{db: db}
	err := db.Reader().QueryRow("SELECT coalesce(max(detected_at), 0) FROM alerts").Scan(&r.last)
	if err != nil {
		return nil, fmt.Errorf("read latest alert: %w", err)
	}
	return r, nil
}

// Insert saves alerts in the caller's transaction, which also records that
// their rules are firing. It assigns alert_id and detected_at. Writers run one
// at a time, so detected_at never goes backwards and a client that polls with
// since cannot skip an alert.
func (r *Repository) Insert(tx *sql.Tx, alerts []Alert) error {
	if len(alerts) == 0 {
		return nil
	}
	insert, err := tx.Prepare(`INSERT INTO alerts
		(alert_id, user_id, rule_id, symbol, triggered_at, detected_at, trigger_values) VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return fmt.Errorf("prepare alert: %w", err)
	}
	defer func() { _ = insert.Close() }()
	detectedAt := r.now()
	for _, a := range alerts {
		values, err := json.Marshal(a.Values, json.Deterministic(true))
		if err != nil {
			return fmt.Errorf("encode alert values: %w", err)
		}
		_, err = insert.Exec(uuid.NewV7().String(), a.UserID, a.RuleID, a.Symbol, a.TriggeredAt, detectedAt, string(values))
		if err != nil {
			return fmt.Errorf("insert alert: %w", err)
		}
	}
	return nil
}

func (r *Repository) now() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.last = max(r.last, time.Now().Truncate(time.Microsecond).UnixNano())
	return r.last
}

// Since returns the user's alerts detected at or after since, oldest first.
func (r *Repository) Since(ctx context.Context, userID string, since int64) ([]Alert, error) {
	rows, err := r.db.Reader().QueryContext(ctx, `SELECT alert_id, rule_id, symbol, triggered_at, detected_at, trigger_values
		FROM alerts WHERE user_id = ? AND detected_at >= ? ORDER BY detected_at, alert_id`, userID, since)
	if err != nil {
		return nil, fmt.Errorf("query alerts: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var alerts []Alert
	for rows.Next() {
		a := Alert{UserID: userID}
		var values string
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &a.TriggeredAt, &a.DetectedAt, &values); err != nil {
			return nil, fmt.Errorf("read alert: %w", err)
		}
		if err := json.Unmarshal([]byte(values), &a.Values); err != nil {
			return nil, fmt.Errorf("decode alert values: %w", err)
		}
		alerts = append(alerts, a)
	}
	return alerts, rows.Err()
}
