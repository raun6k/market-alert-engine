package marketdata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"time"

	"alertengine/platform/sqlite"
)

// entry is a saved API response. An empty body means that the API has no data
// for the symbol, which is worth remembering too.
type entry struct {
	body      []byte
	fetchedAt time.Time
}

// cache keeps API responses in the database, so that a restart does not spend
// credits on data the engine already has.
type cache struct {
	client  *Client
	db      *sqlite.DB
	flights flights
}

// get returns the saved response while fresh accepts it, and otherwise fetches
// a new one. Concurrent callers share the call.
func (c *cache) get(ctx context.Context, endpoint, symbol string, query url.Values, p *Priority, fresh func(entry) bool) (entry, error) {
	params := query.Encode()
	saved, found, err := c.read(ctx, endpoint, symbol, params)
	if err != nil || found && fresh(saved) {
		return saved, err
	}
	err = c.flights.do(ctx, endpoint+" "+symbol+" "+params, p, func(ctx context.Context, p *Priority) error {
		// Another run may have finished since the caller looked.
		if saved, found, err := c.read(ctx, endpoint, symbol, params); err != nil || found && fresh(saved) {
			return err
		}
		q := url.Values{}
		for name, values := range query {
			q[name] = values
		}
		if symbol != "" {
			q.Set("symbol", symbol)
		}
		resp, err := c.client.Get(ctx, endpoint, q, p)
		if err != nil && !NoData(err) {
			return err
		}
		return c.write(endpoint, symbol, params, entry{resp.Body, resp.SentAt})
	})
	if err != nil {
		return entry{}, err
	}
	fetched, _, err := c.read(ctx, endpoint, symbol, params)
	return fetched, err
}

func (c *cache) read(ctx context.Context, endpoint, symbol, params string) (entry, bool, error) {
	var e entry
	var fetchedAt int64
	err := c.db.Reader().QueryRowContext(ctx, "SELECT body, fetched_at FROM api_cache WHERE endpoint = ? AND symbol = ? AND params = ?",
		endpoint, symbol, params).Scan(&e.body, &fetchedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return entry{}, false, nil
	}
	if err != nil {
		return entry{}, false, fmt.Errorf("read cached %s: %w", endpoint, err)
	}
	e.fetchedAt = time.Unix(0, fetchedAt)
	return e, true, nil
}

func (c *cache) write(endpoint, symbol, params string, e entry) error {
	if e.body == nil {
		e.body = []byte{}
	}
	return c.db.Write(func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO api_cache (endpoint, symbol, params, body, fetched_at) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT (endpoint, symbol, params) DO UPDATE SET body = excluded.body, fetched_at = excluded.fetched_at`,
			endpoint, symbol, params, e.body, e.fetchedAt.UnixNano())
		if err != nil {
			return fmt.Errorf("cache %s: %w", endpoint, err)
		}
		return nil
	})
}
