package engine

import (
	"context"
	"errors"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// REPEATABLE READ read views (catalog_read_view.go): a transaction of a
// REPEATABLE READ (or SERIALIZABLE) session reads one snapshot, taken at
// its first consistent read as InnoDB assigns its read view, not at
// START TRANSACTION; WITH CONSISTENT SNAPSHOT takes it at once. With
// autocommit off, a SELECT reading a table begins the transaction (and
// so takes the view). Locking reads and the reads a data change or
// CREATE TABLE ... SELECT makes for itself read current rows, as InnoDB's
// locking reads do.

// errConsistentSnapshotIgnored is InnoDB's warning 138: WITH CONSISTENT
// SNAPSHOT under another isolation level takes no snapshot.
var errConsistentSnapshotIgnored = errors.New("InnoDB: WITH CONSISTENT SNAPSHOT was ignored because this phrase can only be used with REPEATABLE READ isolation level.") //nolint:staticcheck // MySQL's message (138)

// currentReadKey marks a query that reads current rows rather than the
// transaction's read view (CREATE TABLE ... SELECT).
type currentReadKey struct{}

func withCurrentRead(ctx context.Context) context.Context {
	return context.WithValue(ctx, currentReadKey{}, true)
}

// beginReadView gives the transaction just begun its read view: now for
// WITH CONSISTENT SNAPSHOT, at its first consistent read for a REPEATABLE
// READ or SERIALIZABLE session. A session that chose another level ignores
// WITH CONSISTENT SNAPSHOT with warning 138; one that chose none (the
// server's READ COMMITTED default) still takes it, as clients written for
// MySQL's REPEATABLE READ default rely on it.
func (db *DB) beginReadView(sess *Session, consistent bool) {
	iso := ""
	if sess != nil {
		iso = sess.isolationNow()
	}
	if consistent {
		if iso != "" && iso != "REPEATABLE-READ" {
			catalog.NoteWarning(errConsistentSnapshotIgnored)
			if iso == "SERIALIZABLE" {
				db.catalog.DeferTransactionSnapshot()
			}
			return
		}
		// The transaction's SELECTs read the database as of now
		// (catalog_read_snapshot.go); writes and locking reads see
		// current rows, as in InnoDB.
		if snap, ok := db.catalog.BeginReadSnapshot(nil); ok {
			db.catalog.SetTransactionSnapshot(snap)
		} else if log := db.options.CoreStorage.Logger; log != nil {
			log.Warnf("consistent snapshot requested: no snapshot could be taken; reads are read committed")
		}
		return
	}
	if iso == "REPEATABLE-READ" || iso == "SERIALIZABLE" {
		db.catalog.DeferTransactionSnapshot()
	}
}

// transactionReadSnapshot is the read view a consistent read of stmt
// uses: the transaction's (taken now when deferred), or nil when the
// transaction has none or the read reads current rows. A table defined
// after the view was taken fails the read (1412).
func (db *DB) transactionReadSnapshot(ctx context.Context, stmt query.Statement) (*catalog.ReadSnapshot, error) {
	if ctx.Value(currentReadKey{}) != nil || ctx.Value(dataChangeQueryKey{}) != nil {
		return nil, nil
	}
	return db.catalog.ConsistentReadSnapshot(func() []string { return db.catalog.ReadTables(stmt) })
}

// startsReadView reports whether stmt, run with autocommit off and no
// transaction open, begins one for its read view: a consistent read of a
// table in a REPEATABLE READ or SERIALIZABLE session (SELECT 1 begins
// none, as in MySQL).
func (db *DB) startsReadView(sess *Session, stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.SelectStmt:
		if s.Locking != nil {
			return false
		}
	case *query.UnionStmt, *query.SelectStmtWithCTE:
	default:
		return false
	}
	if !sess.repeatableReadNow() {
		return false
	}
	for _, name := range db.catalog.ReadTables(stmt) {
		if name == "" {
			continue // ReadTables' entry for the statement-wide guard
		}
		if _, err := db.catalog.GetTable(name); err == nil {
			return true
		}
	}
	return false
}
