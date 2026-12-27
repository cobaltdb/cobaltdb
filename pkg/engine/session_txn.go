package engine

import (
	"context"
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// MySQL transaction rules for sessions (protocol connections).
//
// The engine API is strict: COMMIT or ROLLBACK without a transaction and
// BEGIN inside one are errors. MySQL accepts both (COMMIT and ROLLBACK are
// no-ops, BEGIN commits the open transaction first), and clients rely on
// it: connection pools send ROLLBACK when a connection is returned, and an
// error there discards the connection. MySQL's autocommit = 0, the default
// of Python's DB-API drivers, was ignored: every write committed at once, so
// a later ROLLBACK (which failed) did not undo it. With autocommit off a
// write (or SELECT ... FOR UPDATE) now begins a transaction that lasts until
// COMMIT or ROLLBACK, and turning autocommit back on commits it.
//
// Reads do not begin a transaction: reads see committed data either way
// (read committed), and an idle connection then holds no transaction.

// sessionTxnPrologue applies those rules before stmt runs on sess. done
// reports that the statement has nothing left to do; after, when not nil,
// must run once the statement has succeeded.
func (db *DB) sessionTxnPrologue(ctx context.Context, sess *Session, stmt query.Statement) (done bool, after func(context.Context) error, err error) {
	if err := xaRefusesStatement(sess, stmt); err != nil {
		return true, nil, err
	}
	active := db.catalog.IsTransactionActive()
	commits := causesImplicitCommit(stmt)
	if lt, ok := stmt.(*query.LockTablesStmt); ok && lt.Unlock {
		commits = db.tableLocks.holdsTableLocks(sess)
	}
	if active && commits {
		// MySQL commits the open transaction before DDL and the other
		// statements of its implicit-commit list, and the statement then
		// runs outside it. Here DDL joined the transaction, so a ROLLBACK
		// undid both, and the protocol kept reporting a transaction that
		// MySQL clients knew had ended (PHP's PDO then refused to begin the
		// next: "There is already an active transaction", Drupal's install).
		if _, err := db.execute(ctx, "", &query.CommitStmt{}, nil); err != nil {
			return true, nil, err
		}
		active = false
	}
	switch s := stmt.(type) {
	case *query.CommitStmt:
		sess.transactionEnded()
		return db.completeTransaction(ctx, sess, active, s.Chain, s.Release)
	case *query.RollbackStmt:
		if s.ToSavepoint == "" {
			sess.transactionEnded()
		}
		if !active && s.ToSavepoint != "" {
			// MySQL: no transaction holds the savepoint (1305).
			return true, nil, fmt.Errorf("savepoint '%s' does not exist", s.ToSavepoint)
		}
		if s.ToSavepoint == "" {
			return db.completeTransaction(ctx, sess, active, s.Chain, s.Release)
		}
		return !active, nil, nil
	case *query.BeginStmt:
		// MySQL: starting a transaction releases the session's table locks.
		if db.tableLocks != nil {
			db.tableLocks.release(sess)
		}
		if active {
			_, err = db.execute(ctx, "", &query.CommitStmt{}, nil)
		}
		return false, nil, err
	case *query.SetVarStmt:
		if sess.Autocommit() {
			return false, nil, nil
		}
		return false, func(ctx context.Context) error {
			if sess.Autocommit() && db.catalog.IsTransactionActive() {
				_, err := db.execute(ctx, "", &query.CommitStmt{}, nil)
				return err
			}
			return nil
		}, nil
	case *query.ReleaseSavepointStmt:
		if !active {
			// MySQL: no transaction holds the savepoint (1305).
			return true, nil, fmt.Errorf("savepoint '%s' does not exist", s.Name)
		}
	case *query.SavepointStmt:
		// MySQL: with autocommit on and no transaction a SAVEPOINT is
		// accepted and does nothing (a later ROLLBACK TO it fails, 1305);
		// with autocommit off the session is always in a transaction, so
		// it begins one (JDBC sets savepoints right after
		// setAutoCommit(false); Keycloak's migrations failed with
		// "SAVEPOINT can only be used within a transaction").
		if !active && sess.Autocommit() {
			return true, nil, nil
		}
	case *query.InsertStmt, *query.UpdateStmt, *query.DeleteStmt:
	case *query.SelectStmt:
		if s.Locking == nil {
			// A consistent read begins a REPEATABLE READ transaction
			// for its read view (read_view.go).
			return false, nil, db.beginForReadView(ctx, sess, stmt, active)
		}
	case *query.UnionStmt, *query.SelectStmtWithCTE:
		return false, nil, db.beginForReadView(ctx, sess, stmt, active)
	default:
		return false, nil, nil
	}
	if !active && !sess.Autocommit() {
		_, err = db.execute(ctx, "", &query.BeginStmt{}, nil)
	}
	return false, nil, err
}

// completeTransaction applies COMMIT's or ROLLBACK's completion type:
// AND CHAIN begins a new transaction with the ended one's access mode once
// it ended, and RELEASE asks the server to close the connection after its
// answer (Session.TakeRelease). active reports an open transaction; with
// none the statement has nothing else to do.
func (db *DB) completeTransaction(ctx context.Context, sess *Session, active, chain, release bool) (bool, func(context.Context) error, error) {
	if release {
		sess.requestRelease()
	}
	if !chain {
		return !active, nil, nil
	}
	readOnly := sess.readOnlyNow()
	if mt, ok := db.catalog.ManagerTransaction().(*txn.Transaction); ok && mt != nil {
		readOnly = mt.ReadOnly
	}
	begin := func(ctx context.Context) error {
		_, err := db.execute(ctx, "", &query.BeginStmt{ReadOnly: readOnly, ReadWrite: !readOnly}, nil)
		return err
	}
	if !active {
		return true, nil, begin(ctx)
	}
	return false, begin, nil
}

// beginForReadView begins the transaction a consistent read of stmt
// starts with autocommit off (startsReadView).
func (db *DB) beginForReadView(ctx context.Context, sess *Session, stmt query.Statement, active bool) error {
	if active || sess.Autocommit() || !db.startsReadView(sess, stmt) {
		return nil
	}
	_, err := db.execute(ctx, "", &query.BeginStmt{}, nil)
	return err
}

// InTransaction reports whether the calling goroutine (a connection's
// goroutine) has a transaction open, for the server status flags.
func (db *DB) InTransaction() bool {
	if db.closed.Load() || db.catalog == nil {
		return false
	}
	return db.catalog.IsTransactionActive()
}

// TransactionUntouched reports whether the calling goroutine's open
// transaction has done nothing yet that ending it would lose, and whether
// it was begun WITH CONSISTENT SNAPSHOT (Catalog.TransactionUntouched).
func (db *DB) TransactionUntouched() (untouched, snapshot bool) {
	if db.closed.Load() || db.catalog == nil {
		return false, false
	}
	return db.catalog.TransactionUntouched()
}

// causesImplicitCommit reports whether MySQL commits an open transaction
// before stmt: DDL (CREATE/ALTER/DROP of tables, indexes, views, routines,
// triggers, events, databases; RENAME and TRUNCATE TABLE), LOCK TABLES and
// the table maintenance statements. Temporary tables are exempt.
func causesImplicitCommit(stmt query.Statement) bool {
	switch s := stmt.(type) {
	case *query.CreateTableStmt:
		return !s.Temporary
	case *query.DropTableStmt:
		return !s.Temporary
	case *query.CreateViewStmt:
		return !s.Temporary
	case *query.AlterTableStmt, *query.CreateIndexStmt, *query.DropIndexStmt, *query.DropViewStmt,
		*query.CreateProcedureStmt, *query.DropProcedureStmt, *query.AlterRoutineStmt, *query.CreateTriggerStmt, *query.DropTriggerStmt,
		*query.CreateEventStmt, *query.AlterEventStmt, *query.DropEventStmt,
		*query.CreateDatabaseStmt, *query.AlterDatabaseStmt, *query.DropDatabaseStmt,
		*query.CreateFTSIndexStmt, *query.CreateVectorIndexStmt, *query.CreateMaterializedViewStmt,
		*query.DropMaterializedViewStmt, *query.TableMaintenanceStmt:
		return true
	case *query.LockTablesStmt:
		// UNLOCK TABLES commits only when LOCK TABLES locked tables
		// (sessionTxnPrologue): mysqldump --single-transaction sends it
		// right after START TRANSACTION WITH CONSISTENT SNAPSHOT, and
		// committing there ended its snapshot (ROLLBACK TO SAVEPOINT sp then
		// failed with 1305).
		return !s.Unlock
	case *query.DeleteStmt:
		return s.Truncate
	}
	return false
}
