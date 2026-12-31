package engine

import (
	"context"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// consistentReadKey marks a context whose statement is already run by
// consistentRead (a UNION's branches), so they are not wrapped again.
type consistentReadKey struct{}

// consistentReadTries is how many times a read runs before it runs with
// writes excluded.
const consistentReadTries = 3

// consistentRead runs read so that it sees every commit (and every direct
// write statement) entirely or not at all: SELECT scans without the catalog
// lock while commits apply their rows one at a time, and it used to see
// part of a commit (ROUND-3 T4). read runs while no write to the tables it
// reads is applied, and runs again when one was; after consistentReadTries
// it runs with writes excluded (catalog.WithWritesExcluded). SELECT ... FOR
// UPDATE already holds writes off for its whole run.
func (db *DB) consistentRead(ctx context.Context, stmt query.Statement, read func(context.Context) error) error {
	if ctx.Value(consistentReadKey{}) != nil || isForUpdateStatement(stmt) {
		return read(ctx)
	}
	// A transaction with a consistent snapshot reads it: one moment for
	// every statement, so nothing to check.
	snap, err := db.transactionReadSnapshot(ctx, stmt)
	if err != nil {
		return err
	}
	if snap != nil {
		unbind := snap.Bind()
		defer unbind()
		return read(context.WithValue(ctx, consistentReadKey{}, true))
	}
	ctx = context.WithValue(ctx, consistentReadKey{}, true)
	tables := db.catalog.ReadTables(stmt)
	atomicOK := db.catalog.AtomicScanEligible(stmt, tables)
	for try := 0; try < consistentReadTries; try++ {
		versions, ok := db.catalog.ReadVersions(tables)
		if !ok {
			continue
		}
		// A read of one table copies the table's rows atomically and works
		// on the copy (catalog_atomic_scan.go), so a long read of a busy
		// table is not rerun and does not stop every write. Reads that do
		// not copy (index lookups) are checked as before.
		var endAtomic func() bool
		if atomicOK {
			endAtomic = db.catalog.BeginAtomicScan()
		}
		err := read(ctx)
		atomic := endAtomic != nil && endAtomic()
		if err != nil {
			return err
		}
		if consistentReadTryHook != nil {
			consistentReadTryHook()
		}
		if atomic || db.catalog.ReadVersionsUnchanged(tables, versions) {
			return nil
		}
		// Disturbed: read again from a snapshot of the tables, which
		// commits cannot disturb (catalog_read_snapshot.go).
		if snap, ok := db.catalog.BeginReadSnapshot(tables); ok {
			unbind := snap.Bind()
			err := read(ctx)
			unbind()
			snap.Release()
			return err
		}
	}
	readsWithWritesExcluded.Add(1)
	return db.catalog.WithWritesExcluded(tables, func() error { return read(ctx) })
}

// consistentReadTryHook, set by tests only, runs after each try's read.
var consistentReadTryHook func()

// readsWithWritesExcluded counts reads that ran with every write excluded
// (tests check that long single-table reads no longer do).
var readsWithWritesExcluded atomic.Int64

func isForUpdateStatement(stmt query.Statement) bool {
	s, ok := stmt.(*query.SelectStmt)
	return ok && s.Locking != nil && (s.Locking.Mode == "UPDATE" || s.Locking.Mode == "SHARE")
}
