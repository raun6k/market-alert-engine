// Package sqlite opens the engine's database: one writer connection, a pool of
// read-only connections and a lock that keeps a second engine out.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" driver
)

const (
	writeTimeout = 10 * time.Second
	readers      = 8
)

// ErrCommitUnknown means a commit failed in a way that leaves its outcome
// unknown. Memory may disagree with the database, so the engine must exit and
// reload.
var ErrCommitUnknown = errors.New("commit outcome unknown")

// DB is an open, locked and migrated database.
type DB struct {
	writer *sql.DB
	reader *sql.DB
	lock   *os.File
	fatal  chan error
}

// Open locks the database, opens it and applies pending migrations.
func Open(path string) (*DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, fmt.Errorf("create database folder: %w", err)
	}
	lock, err := acquireLock(path + ".lock")
	if err != nil {
		return nil, err
	}
	db := &DB{lock: lock, fatal: make(chan error, 1)}
	if db.writer, err = open(path, 1, "_txlock=immediate"); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if err := migrate(db.writer); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	if db.reader, err = open(path, readers, "_pragma=query_only(1)"); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

// open sets pragmas in the connection string, because most of them apply to a
// single connection and the pool opens new ones at any time.
func open(path string, connections int, option string) (*sql.DB, error) {
	dsn := "file:" + (&url.URL{Path: path}).EscapedPath() +
		"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&" + option
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(connections)
	db.SetMaxIdleConns(connections)
	if err := db.Ping(); err != nil {
		return nil, errors.Join(fmt.Errorf("open database: %w", err), db.Close())
	}
	return db, nil
}

// acquireLock uses flock because the kernel releases it when the process dies,
// even after kill -9.
func acquireLock(path string) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lock file: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("another engine is using this database (%s): %w", path, err), f.Close())
	}
	return f, nil
}

// Reader returns the read-only pool.
func (d *DB) Reader() *sql.DB { return d.reader }

// Fatal delivers an error after which the process must exit.
func (d *DB) Fatal() <-chan error { return d.fatal }

// Write runs fn in a transaction on the single writer connection. fn must use
// only tx: the writer pool has one connection and would wait for itself. The
// transaction never depends on a request, so a client that disconnects cannot
// undo work the engine has already decided on.
func (d *DB) Write(fn func(tx *sql.Tx) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	tx, err := d.writer.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op after a commit
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		err = fmt.Errorf("%w: %w", ErrCommitUnknown, err)
		select {
		case d.fatal <- err:
		default:
		}
		return err
	}
	return nil
}

// Close closes both pools and releases the lock.
func (d *DB) Close() error {
	var errs []error
	for _, pool := range []*sql.DB{d.reader, d.writer} {
		if pool != nil {
			errs = append(errs, pool.Close())
		}
	}
	return errors.Join(append(errs, d.lock.Close())...)
}
