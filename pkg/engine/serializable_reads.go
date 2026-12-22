package engine

import (
	"context"
	"reflect"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SERIALIZABLE reads: InnoDB turns every plain SELECT of a SERIALIZABLE
// transaction (an explicit one, or any statement with autocommit off)
// into SELECT ... FOR SHARE, so it reads current rows and holds shared
// locks on them until the transaction ends: another transaction's write
// to a row it read waits, and its read of a row another transaction
// wrote waits for that transaction. Every query block is converted,
// subqueries, derived tables, CTEs and set operation branches included.
// An autocommitted SELECT stays a consistent read, as in InnoDB. Rows
// are locked where FOR SHARE locks them (catalog_for_update_join.go:
// base tables with a primary key), with the gaps they read
// (catalog_gap_locks.go), so inserts into a range read are held back.

// serializableReads returns stmt with every SELECT block that has no
// locking clause read FOR SHARE when stmt is a query of a SERIALIZABLE
// transaction that reads a table, else nil.
func (db *DB) serializableReads(ctx context.Context, stmt query.Statement) query.Statement {
	sess := sessionFrom(ctx)
	if sess == nil || sess.isolationNow() != "SERIALIZABLE" || !db.catalog.IsTransactionActive() {
		return nil
	}
	if ctx.Value(currentReadKey{}) != nil || ctx.Value(dataChangeQueryKey{}) != nil {
		return nil // a data change's own reads
	}
	switch s := stmt.(type) {
	case *query.SelectStmt:
		if len(s.Into) > 0 || s.Outfile != nil {
			// Run outside withRowLocks (selectIntoUserVariables,
			// selectIntoOutfile): they stay consistent reads.
			return nil
		}
	case *query.UnionStmt, *query.SelectStmtWithCTE:
	default:
		return nil
	}
	if !db.readsBaseTable(stmt) {
		return nil // SELECT 1, information_schema: nothing to lock
	}
	out := query.CloneStatement(stmt)
	visitQueryNodes(reflect.ValueOf(out), map[uintptr]bool{}, func(n interface{}) {
		if sel, ok := n.(*query.SelectStmt); ok && sel.Locking == nil && sel.From != nil {
			sel.Locking = &query.SelectLockingClause{Mode: "SHARE"}
		}
	})
	return out
}

// readsBaseTable reports whether stmt reads a table of the catalog.
func (db *DB) readsBaseTable(stmt query.Statement) bool {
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
