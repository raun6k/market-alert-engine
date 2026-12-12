package engine

import (
	"context"
	"database/sql"
	"encoding/json/v2"
	"fmt"

	"alertengine/app/alert"
	"alertengine/app/indicator"
	"alertengine/platform/sqlite"
)

type repository struct {
	db     *sqlite.DB
	alerts *alert.Repository
}

// changes is everything one batch of ticks has to save, in one transaction.
type changes struct {
	alerts  []alert.Alert
	firing  []firingChange
	symbols []snapshot
}

type firingChange struct {
	ruleID, symbol string
	firing         bool
	at             int64
}

// snapshot is the saved part of a symbol's state. Candles are saved only for
// EVAL: symbols; live ones are fetched again after a restart.
type snapshot struct {
	symbol string
	seq    int64
	lastAt int64
	price  float64
	open   map[string]Candle
	closed map[string][]Candle
	// oldest is the first candle to keep, by interval.
	oldest map[string]int64
}

func (r repository) save(c changes) error {
	return r.db.Write(func(tx *sql.Tx) error {
		if err := r.alerts.Insert(tx, c.alerts); err != nil {
			return err
		}
		if len(c.firing) > 0 {
			update, err := tx.Prepare(`UPDATE rule_symbol_state SET is_firing = ?,
				last_triggered_at = CASE WHEN ? THEN ? ELSE last_triggered_at END WHERE rule_id = ? AND symbol = ?`)
			if err != nil {
				return fmt.Errorf("prepare firing state: %w", err)
			}
			defer func() { _ = update.Close() }()
			for _, f := range c.firing {
				if _, err := update.Exec(f.firing, f.firing, f.at, f.ruleID, f.symbol); err != nil {
					return fmt.Errorf("save firing state: %w", err)
				}
			}
		}
		for _, s := range c.symbols {
			if err := s.save(tx); err != nil {
				return err
			}
		}
		return nil
	})
}

// save skips a snapshot that is older than the saved one: a late periodic save
// could otherwise bring back an old price and repeat a crossing.
func (s snapshot) save(tx *sql.Tx) error {
	open, err := json.Marshal(s.open)
	if err != nil {
		return fmt.Errorf("encode open candles: %w", err)
	}
	_, err = tx.Exec(`INSERT INTO symbol_state (symbol, seq, last_at, price, open_candles) VALUES (?, ?, ?, ?, ?)
		ON CONFLICT (symbol) DO UPDATE SET seq = excluded.seq, last_at = excluded.last_at, price = excluded.price,
		open_candles = excluded.open_candles WHERE excluded.seq > symbol_state.seq`,
		s.symbol, s.seq, s.lastAt, s.price, string(open))
	if err != nil {
		return fmt.Errorf("save symbol state: %w", err)
	}
	for interval, candles := range s.closed {
		for _, c := range candles {
			_, err := tx.Exec("INSERT OR REPLACE INTO candles (symbol, interval, start, close) VALUES (?, ?, ?, ?)",
				s.symbol, interval, c.Start, c.Close)
			if err != nil {
				return fmt.Errorf("save candle: %w", err)
			}
		}
		_, err := tx.Exec("DELETE FROM candles WHERE symbol = ? AND interval = ? AND start < ?", s.symbol, interval, s.oldest[interval])
		if err != nil {
			return fmt.Errorf("prune candles: %w", err)
		}
	}
	return nil
}

// forget deletes the saved state of symbols the engine no longer tracks.
func (r repository) forget(symbols []string) error {
	if len(symbols) == 0 {
		return nil
	}
	return r.db.Write(func(tx *sql.Tx) error {
		for _, symbol := range symbols {
			for _, table := range []string{"symbol_state", "candles"} {
				if _, err := tx.Exec("DELETE FROM "+table+" WHERE symbol = ?", symbol); err != nil {
					return fmt.Errorf("forget %s: %w", symbol, err)
				}
			}
		}
		return nil
	})
}

// load returns the saved state of every symbol.
func (r repository) load(ctx context.Context) (map[string]state, error) {
	rows, err := r.db.Reader().QueryContext(ctx, "SELECT symbol, seq, last_at, price, open_candles FROM symbol_state")
	if err != nil {
		return nil, fmt.Errorf("query symbol state: %w", err)
	}
	defer func() { _ = rows.Close() }()
	states := map[string]state{}
	for rows.Next() {
		var name, openText string
		st := state{seen: true}
		if err := rows.Scan(&name, &st.seq, &st.lastAt, &st.price, &openText); err != nil {
			return nil, fmt.Errorf("read symbol state: %w", err)
		}
		open := map[string]Candle{}
		if err := json.Unmarshal([]byte(openText), &open); err != nil {
			return nil, fmt.Errorf("decode open candles of %s: %w", name, err)
		}
		for i, interval := range indicator.StreamIntervals {
			st.series[i].open, st.series[i].hasOpen = open[interval], hasKey(open, interval)
		}
		states[name] = st
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return states, r.loadCandles(ctx, states)
}

func hasKey(m map[string]Candle, key string) bool {
	_, ok := m[key]
	return ok
}

func (r repository) loadCandles(ctx context.Context, states map[string]state) error {
	for i, interval := range indicator.StreamIntervals {
		rows, err := r.db.Reader().QueryContext(ctx, "SELECT symbol, start, close FROM candles WHERE interval = ? ORDER BY symbol, start", interval)
		if err != nil {
			return fmt.Errorf("query candles: %w", err)
		}
		for rows.Next() {
			var name string
			var c Candle
			if err := rows.Scan(&name, &c.Start, &c.Close); err != nil {
				_ = rows.Close()
				return fmt.Errorf("read candle: %w", err)
			}
			st := states[name]
			st.series[i].closed = append(st.series[i].closed, c)
			states[name] = st
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("read candles: %w", err)
		}
	}
	return nil
}
