package state

import "context"

// Synchronous returns the current synchronous level of the single connection: 1 is NORMAL, 2 is
// FULL. Tests use it to check that MarkEvicting restores the level.
func (s *Store) Synchronous(ctx context.Context) (int, error) {
	var level int
	err := s.db.QueryRowContext(ctx, `PRAGMA synchronous`).Scan(&level)
	return level, err
}

// MigrationsThrough returns the first count migrations, so that a test can build the database of an
// older schema version and open it with the current code.
func MigrationsThrough(count int) []string { return migrations[:count] }

// SchemaV1 returns migration 1, the first schema that was released, so that a test can build a
// schema version 1 database and open it with the current code.
func SchemaV1() string { return migrations[0] }

// SchemaVersion is the number of migrations of this binary.
func SchemaVersion() int { return len(migrations) }

// The SQL of Report, so that a test can ask SQLite for the query plan of the very statements that
// Report runs.
const (
	ClusterCountsSQL = clusterCountsSQL
	// OtherContentSQL is the statement of RecordsOtherContent, so that a test can ask SQLite for its
	// query plan (buffer contract 6).
	OtherContentSQL = otherContentSQL
)
