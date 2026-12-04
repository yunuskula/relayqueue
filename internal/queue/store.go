// Package queue persists sensor observations and materializes one count per event.
package queue

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"path/filepath"
	"regexp"
	"time"

	_ "modernc.org/sqlite"
)

var (
	ErrEmpty    = errors.New("no job is currently claimable")
	ErrStale    = errors.New("lease expired or superseded")
	ErrConflict = errors.New("event id already belongs to a different sensor")
	label       = regexp.MustCompile("^[a-zA-Z0-9][a-zA-Z0-9._-]{0,95}$")
)

const clockSQL = "CAST(unixepoch('subsec') * 1000 AS INTEGER)"

const schema = `
CREATE TABLE IF NOT EXISTS jobs (
    seq INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    sensor TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    available_ms INTEGER NOT NULL DEFAULT (CAST(unixepoch('subsec') * 1000 AS INTEGER)),
    done INTEGER NOT NULL DEFAULT 0 CHECK(done IN (0,1))
) STRICT;
CREATE INDEX IF NOT EXISTS ready ON jobs(available_ms, seq) WHERE done=0;
CREATE TABLE IF NOT EXISTS receipts (job_id TEXT PRIMARY KEY REFERENCES jobs(id)) STRICT;
CREATE TABLE IF NOT EXISTS totals (sensor TEXT PRIMARY KEY, observations INTEGER NOT NULL) STRICT;
`

type Store struct{ db *sql.DB }
type Lease struct {
	ID         string
	Generation int64
}
type Event struct {
	ID     string `json:"id"`
	Sensor string `json:"sensor"`
}

func Open(path string) (*Store, error) {
	if path == "" {
		return nil, errors.New("database path is required")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	slash := filepath.ToSlash(abs)
	if slash[0] != '/' {
		slash = "/" + slash
	}
	uri := url.URL{Scheme: "file", Path: slash}
	params := url.Values{"_pragma": {"busy_timeout(10000)", "foreign_keys(ON)", "synchronous(FULL)"}, "_txlock": {"immediate"}}
	uri.RawQuery = params.Encode()
	db, err := sql.Open("sqlite", uri.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	var mode string
	if err = db.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); err == nil && mode != "wal" {
		err = fmt.Errorf("WAL unavailable: %s", mode)
	}
	if err == nil {
		_, err = db.Exec(schema)
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{db}, nil
}
func (s *Store) Close() error { return s.db.Close() }

// Enqueue commits the entire batch or none of it. An identical retry is a no-op.
func (s *Store) Enqueue(ctx context.Context, events []Event) error {
	for _, e := range events {
		if !label.MatchString(e.ID) || !label.MatchString(e.Sensor) {
			return errors.New("invalid id or sensor: use 1–96 ASCII label characters")
		}
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, e := range events {
		res, err := tx.ExecContext(ctx, "INSERT INTO jobs(id,sensor) VALUES(?,?) ON CONFLICT(id) DO NOTHING", e.ID, e.Sensor)
		if err != nil {
			return err
		}
		inserted, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if inserted == 0 {
			var sensor string
			if err = tx.QueryRowContext(ctx, "SELECT sensor FROM jobs WHERE id=?", e.ID).Scan(&sensor); err != nil {
				return err
			}
			if sensor != e.Sensor {
				return fmt.Errorf("%w: %s", ErrConflict, e.ID)
			}
		}
	}
	return tx.Commit()
}

// Claim uses a single write statement. A takeover increments the fencing generation.
func (s *Store) Claim(ctx context.Context, ttl time.Duration) (Lease, error) {
	if ttl < time.Millisecond || ttl > 24*time.Hour {
		return Lease{}, errors.New("lease must be between 1ms and 24h")
	}
	var j Lease
	err := s.db.QueryRowContext(ctx, `UPDATE jobs SET attempts=attempts+1,available_ms=`+clockSQL+`+?
      WHERE seq=(SELECT seq FROM jobs WHERE done=0 AND available_ms<=`+clockSQL+`
      ORDER BY available_ms,seq LIMIT 1) RETURNING id,attempts`, ttl.Milliseconds()).Scan(&j.ID, &j.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return Lease{}, ErrEmpty
	}
	return j, err
}

type checkpoint func(string)

func mark(f checkpoint, phase string) {
	if f != nil {
		f(phase)
	}
}

func (s *Store) apply(ctx context.Context, j Lease, observe checkpoint) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var sensor string
	err = tx.QueryRowContext(ctx, `SELECT sensor FROM jobs WHERE id=? AND attempts=? AND done=0 AND available_ms>`+clockSQL, j.ID, j.Generation).Scan(&sensor)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrStale
	}
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO receipts(job_id) VALUES(?) ON CONFLICT DO NOTHING", j.ID)
	if err != nil {
		return err
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 {
		_, err = tx.ExecContext(ctx, `INSERT INTO totals VALUES(?,1) ON CONFLICT(sensor) DO UPDATE SET observations=observations+1`, sensor)
		if err != nil {
			return err
		}
	}
	mark(observe, "before_effect_commit")
	return tx.Commit()
}

func (s *Store) ack(ctx context.Context, j Lease) error {
	res, err := s.db.ExecContext(ctx, `UPDATE jobs SET done=1 WHERE id=? AND attempts=? AND done=0 AND available_ms>`+clockSQL+`
       AND EXISTS(SELECT 1 FROM receipts WHERE job_id=jobs.id)`, j.ID, j.Generation)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrStale
	}
	return nil
}

// ProcessOne claims one observation, commits its local effect, then acknowledges the job.
func (s *Store) ProcessOne(ctx context.Context, ttl time.Duration) error {
	return s.processOne(ctx, ttl, nil)
}
func (s *Store) processOne(ctx context.Context, ttl time.Duration, observe checkpoint) error {
	j, err := s.Claim(ctx, ttl)
	if err != nil {
		return err
	}
	mark(observe, "after_claim")
	if err = s.apply(ctx, j, observe); err != nil {
		return err
	}
	mark(observe, "after_effect_commit")
	if err = s.ack(ctx, j); err != nil {
		return err
	}
	mark(observe, "after_ack")
	return nil
}

type Status struct {
	Jobs         int `json:"jobs"`
	Done         int `json:"done"`
	Receipts     int `json:"receipts"`
	Observations int `json:"observations"`
	Deliveries   int `json:"deliveries"`
}

func (s *Store) Status(ctx context.Context) (Status, error) {
	var v Status
	err := s.db.QueryRowContext(ctx, `SELECT count(*),coalesce(sum(done),0),(SELECT count(*) FROM receipts),
        (SELECT coalesce(sum(observations),0) FROM totals),coalesce(sum(attempts),0) FROM jobs`).Scan(&v.Jobs, &v.Done, &v.Receipts, &v.Observations, &v.Deliveries)
	return v, err
}

// Totals returns the durable per-sensor projection.
func (s *Store) Totals(ctx context.Context) (map[string]int64, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT sensor, observations FROM totals")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int64)
	for rows.Next() {
		var key string
		var n int64
		if err := rows.Scan(&key, &n); err != nil {
			return nil, err
		}
		counts[key] = n
	}
	return counts, rows.Err()
}
