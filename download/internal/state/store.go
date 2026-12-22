package state

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"

	_ "modernc.org/sqlite" // registers the database/sql driver
)

const (
	driverName = "sqlite"

	// busy_timeout comes first, so that it already covers the pragmas after it. temp_store keeps
	// SQLite off the read-only root file system of the container.
	readWriteParameters = "_pragma=busy_timeout(5000)" +
		"&_pragma=journal_mode(WAL)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=foreign_keys(ON)" +
		"&_pragma=temp_store(MEMORY)"
	readOnlyParameters = "mode=ro" +
		"&_pragma=busy_timeout(5000)" +
		"&_pragma=temp_store(MEMORY)"

	// The single connection serialises all access within the process, which rules out lock
	// conflicts between its own transactions.
	maxOpenConnections = 1

	schemaVersionSQL = `PRAGMA user_version`

	// An up-to-date database runs no migration, so without this write a read-only database file
	// would only be noticed at the first heartbeat.
	writeCheckSQL = `UPDATE service_status SET id = 1`
)

var errSchemaMismatch = errors.New("unsupported schema version")

// migrations is applied in order, forward only. The entry at index i creates schema version i+1.
var migrations = []string{
	`CREATE TABLE files (
		id                INTEGER PRIMARY KEY,
		cluster           TEXT    NOT NULL,
		node              TEXT    NOT NULL,
		remote_path       TEXT    NOT NULL,
		remote_modified   TEXT    NOT NULL,
		remote_size       INTEGER NOT NULL,
		service           TEXT    NOT NULL,
		name              TEXT    NOT NULL,
		priority          INTEGER NOT NULL,
		status            TEXT    NOT NULL
		                  CHECK (status IN ('pending', 'failed', 'stored', 'lost', 'ingested',
		                                    'evicting', 'evicted')),
		first_seen_at     INTEGER NOT NULL,
		last_seen_full_at INTEGER,
		attempts          INTEGER NOT NULL DEFAULT 0,
		next_attempt_at   INTEGER NOT NULL,
		last_error        TEXT    NOT NULL DEFAULT '',
		rel_path          TEXT,
		sha256            TEXT,
		stored_size       INTEGER,
		stored_at         INTEGER,
		lost_reason       TEXT,
		lost_at           INTEGER,
		ingested_at       INTEGER,
		evicted_at        INTEGER,
		evict_reason      TEXT,
		UNIQUE (cluster, node, remote_path, remote_modified, remote_size)
	);
	CREATE INDEX files_open ON files (cluster, node, priority, first_seen_at, id)
		WHERE status IN ('pending', 'failed');
	CREATE INDEX files_stored_id ON files (id) WHERE status IN ('stored', 'evicting');
	CREATE INDEX files_stored_at ON files (stored_at, id) WHERE status = 'stored';
	CREATE INDEX files_stored_path ON files (rel_path) WHERE status = 'stored';
	CREATE INDEX files_ingested ON files (ingested_at) WHERE status = 'ingested';
	CREATE INDEX files_evicted ON files (evicted_at) WHERE status = 'evicted';
	CREATE INDEX files_lost ON files (lost_at) WHERE status = 'lost';
	CREATE TABLE service_status (
		id                INTEGER PRIMARY KEY CHECK (id = 1),
		heartbeat_at      INTEGER,
		disk_level        TEXT    NOT NULL DEFAULT '',
		disk_free_bytes   INTEGER NOT NULL DEFAULT 0,
		disk_since        INTEGER,
		disk_checked_at   INTEGER,
		disk_error        TEXT    NOT NULL DEFAULT '',
		sweep_at          INTEGER,
		sweep_ingested    INTEGER NOT NULL DEFAULT 0,
		sweep_evicted     INTEGER NOT NULL DEFAULT 0,
		sweep_failed      INTEGER NOT NULL DEFAULT 0,
		sweep_purged_rows INTEGER NOT NULL DEFAULT 0,
		sweep_pruned_dirs INTEGER NOT NULL DEFAULT 0,
		sweep_error       TEXT    NOT NULL DEFAULT '',
		volume_id         TEXT    NOT NULL DEFAULT ''
	);
	INSERT INTO service_status (id) VALUES (1);`,
	// Migration 1 stays untouched. Every schema change is a new entry.
	migrationLogPath,
	migrationNodeServices,
	migrationLive,
	migrationReportCounts,
	migrationNoMerge,
	migrationRelPath,
}

// Store is the SQLite state of one instance.
type Store struct {
	db *sql.DB
}

// Open opens the database read-write, creating it and migrating it forward if needed.
//
// path is the database file. Its folder must exist.
//
// It returns the store, which the caller must close. A failure wraps ErrNotWritable with the path
// and the current UID. A database newer than this binary is refused with a different error,
// because no change of file rights would help.
func Open(path string) (*Store, error) {
	db, err := connect(path, readWriteParameters)
	if err != nil {
		return nil, notWritable(path, err)
	}
	if err := prepare(db); err != nil {
		err = errors.Join(err, db.Close())
		if errors.Is(err, errSchemaMismatch) {
			return nil, fmt.Errorf("state: open %s: %w", path, err)
		}
		return nil, notWritable(path, err)
	}
	return &Store{db: db}, nil
}

// OpenReadOnly opens an existing database for reading and never creates one.
//
// path is the database file.
//
// It returns the store, which the caller must close. It fails if the file does not exist or if
// its schema version differs from the one this binary knows.
func OpenReadOnly(path string) (*Store, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, fmt.Errorf("state: open read-only: %w", err)
	}
	db, err := connect(path, readOnlyParameters)
	if err != nil {
		return nil, fmt.Errorf("state: open read-only %s: %w", path, err)
	}
	if err := requireCurrentSchema(db); err != nil {
		return nil, fmt.Errorf("state: open read-only %s: %w", path, errors.Join(err, db.Close()))
	}
	return &Store{db: db}, nil
}

// Close releases the database.
//
// It returns the error of the driver, if any.
func (s *Store) Close() error {
	if err := s.db.Close(); err != nil {
		return fmt.Errorf("state: close: %w", err)
	}
	return nil
}

func notWritable(path string, cause error) error {
	return fmt.Errorf("%w: %s (uid %d): %v", ErrNotWritable, path, os.Getuid(), cause)
}

func connect(path, parameters string) (*sql.DB, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	target := url.URL{Scheme: "file", Path: absolute, RawQuery: parameters}
	db, err := sql.Open(driverName, target.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(maxOpenConnections)
	if err := db.Ping(); err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return db, nil
}

func prepare(db *sql.DB) error {
	if err := migrate(db); err != nil {
		return err
	}
	_, err := db.Exec(writeCheckSQL)
	return err
}

func schemaVersion(db *sql.DB) (int, error) {
	var version int
	err := db.QueryRow(schemaVersionSQL).Scan(&version)
	return version, err
}

func migrate(db *sql.DB) error {
	version, err := schemaVersion(db)
	if err != nil {
		return err
	}
	if version > len(migrations) {
		return fmt.Errorf("%w: database has %d, this binary knows up to %d",
			errSchemaMismatch, version, len(migrations))
	}
	for next := version + 1; next <= len(migrations); next++ {
		if err := applyMigration(db, next); err != nil {
			return fmt.Errorf("migration %d: %w", next, err)
		}
	}
	return nil
}

func applyMigration(db *sql.DB, version int) error {
	ctx := context.Background()
	return withTx(ctx, db, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, migrations[version-1]); err != nil {
			return err
		}
		// A pragma takes no bound parameter. version is a local counter, not input.
		_, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", version))
		return err
	})
}

// requireCurrentSchema also refuses an older schema, because a reader cannot migrate and its
// queries would fail with a confusing SQL error.
func requireCurrentSchema(db *sql.DB) error {
	version, err := schemaVersion(db)
	if err != nil {
		return err
	}
	if version != len(migrations) {
		return fmt.Errorf("%w: database has %d, this binary needs %d",
			errSchemaMismatch, version, len(migrations))
	}
	return nil
}

// txBeginner is satisfied by *sql.DB and *sql.Conn.
type txBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// withTx runs work in a transaction and commits it if work returns nil.
func withTx(ctx context.Context, db txBeginner, work func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := work(tx); err != nil {
		// A cancelled context has already rolled the transaction back.
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return errors.Join(err, rollbackErr)
		}
		return err
	}
	return tx.Commit()
}

// queryer is satisfied by *sql.DB and *sql.Tx.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// eachRow runs a query and calls fn for every row. It closes the rows and returns the first error
// of the query, of fn or of the iteration.
func eachRow(ctx context.Context, q queryer, query string, args []any, fn func(*sql.Rows) error) error {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// preparedQuery lets a prepared statement stand in for a queryer. The statement already holds its
// SQL, so the query text that eachRow passes is ignored.
type preparedQuery struct{ statement *sql.Stmt }

func (p preparedQuery) QueryContext(ctx context.Context, _ string, args ...any) (*sql.Rows, error) {
	return p.statement.QueryContext(ctx, args...)
}
