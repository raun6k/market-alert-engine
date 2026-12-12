package sqlite

import (
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
)

func TestSecondEngineIsRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test.db")
	db, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Error("two engines opened the same database")
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(path) // the migrations are not applied twice
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Error(err)
	}
}

func TestReadersAndWritersDoNotBlockEachOther(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for range 100 {
				err := db.Write(func(tx *sql.Tx) error {
					_, err := tx.Exec("INSERT INTO symbol_state VALUES ('A', 1, 1, 1, '{}') ON CONFLICT DO UPDATE SET seq = seq + 1")
					return err
				})
				if err != nil {
					t.Error(err)
				}
			}
		})
		wg.Go(func() {
			for range 100 {
				var n int
				if err := db.Reader().QueryRow("SELECT count(*) FROM symbol_state").Scan(&n); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	var seq int
	if err := db.Reader().QueryRow("SELECT seq FROM symbol_state").Scan(&seq); err != nil || seq != 800 {
		t.Errorf("got %d writes, %v; want 800", seq, err)
	}
	if _, err := db.Reader().Exec("DELETE FROM symbol_state"); err == nil {
		t.Error("the reader pool accepted a write")
	}
}

func TestFailedWriteIsRolledBack(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	broken := errors.New("broken")
	err = db.Write(func(tx *sql.Tx) error {
		if _, err := tx.Exec("INSERT INTO symbol_state VALUES ('A', 1, 1, 1, '{}')"); err != nil {
			return err
		}
		return broken
	})
	var n int
	if scanErr := db.Reader().QueryRow("SELECT count(*) FROM symbol_state").Scan(&n); !errors.Is(err, broken) || scanErr != nil || n != 0 {
		t.Errorf("got %v, %v and %d rows", err, scanErr, n)
	}
}
