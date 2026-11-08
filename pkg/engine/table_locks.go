package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Table locks: LOCK TABLES t READ|WRITE, ..., FLUSH TABLES WITH READ LOCK
// and UNLOCK TABLES. They were accepted and ignored, so mysqldump's default
// mode (LOCK TABLES every table READ, dump, UNLOCK TABLES) produced a dump
// whose tables came from different moments while the server took writes,
// and FLUSH TABLES (mysqldump --lock-all-tables, --source-data) failed to
// parse.
//
// A lock belongs to the session that took it. While a session holds a READ
// or WRITE lock on a table, or a global read lock, writes of other sessions
// to that table (statements and COMMITs applying buffered writes) wait
// until it is released (UNLOCK TABLES, LOCK TABLES again, BEGIN, the end
// of the connection) or tableLockWaitTimeout passes. Reads are never
// blocked: a WRITE lock only keeps other sessions from writing. A session
// cannot write a table it holds READ-locked (MySQL error 1099).
//
// Writers hold writeGate shared while they check the locks and write; a
// session taking a lock registers it and then drains the gate, so a write
// that passed the check before the lock existed finishes first and every
// later one sees the lock.

// tableLockWaitTimeout is how long a write waits for a table lock (MySQL's
// innodb_lock_wait_timeout default) unless its context ends first.
var tableLockWaitTimeout = 50 * time.Second

// ErrTableLockWaitTimeout is returned when a write waited too long for a
// table locked by another session (MySQL error 1205).
var ErrTableLockWaitTimeout = errors.New("lock wait timeout exceeded; try restarting transaction")

// ErrTableReadLocked is returned when a session writes a table it holds a
// READ lock on (MySQL error 1099).
type ErrTableReadLocked struct{ Table string }

func (e *ErrTableReadLocked) Error() string {
	return fmt.Sprintf("Table '%s' was locked with a READ lock and can't be updated", e.Table)
}

type sessionTableLocks struct {
	tables map[string]bool // lowercased table -> WRITE
	global bool
}

type tableLockManager struct {
	mu      sync.Mutex
	changed chan struct{}
	held    map[*Session]*sessionTableLocks
	count   atomic.Int64 // sessions holding locks: writers skip the manager at 0
	gate    sync.RWMutex
}

func newTableLockManager() *tableLockManager {
	return &tableLockManager{changed: make(chan struct{}), held: map[*Session]*sessionTableLocks{}}
}

// lock replaces sess's locks with those of stmt.
func (m *tableLockManager) lock(sess *Session, stmt *query.LockTablesStmt) {
	m.mu.Lock()
	m.releaseLocked(sess)
	l := &sessionTableLocks{tables: map[string]bool{}, global: stmt.Global}
	for _, t := range stmt.Tables {
		name := strings.ToLower(t.Name)
		l.tables[name] = l.tables[name] || t.Write
	}
	m.held[sess] = l
	m.count.Add(1)
	m.mu.Unlock()
	// Let writes that passed the check before the lock existed finish.
	m.gate.Lock()
	m.gate.Unlock() //nolint:staticcheck // the empty critical section drains the writers
}

// holdsTableLocks reports whether sess holds locks taken by LOCK TABLES
// (not FLUSH TABLES WITH READ LOCK).
func (m *tableLockManager) holdsTableLocks(sess *Session) bool {
	if sess == nil || m.count.Load() == 0 {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	l, ok := m.held[sess]
	return ok && !l.global
}

// release drops sess's table locks.
func (m *tableLockManager) release(sess *Session) {
	if sess == nil || m.count.Load() == 0 {
		return
	}
	m.mu.Lock()
	m.releaseLocked(sess)
	m.mu.Unlock()
}

func (m *tableLockManager) releaseLocked(sess *Session) {
	if _, ok := m.held[sess]; !ok {
		return
	}
	delete(m.held, sess)
	m.count.Add(-1)
	close(m.changed)
	m.changed = make(chan struct{})
}

// enterWrite waits until sess may write tables and returns the function
// that ends the write. The gate is held shared until then.
func (m *tableLockManager) enterWrite(ctx context.Context, sess *Session, tables []string) (func(), error) {
	if len(tables) == 0 {
		return func() {}, nil
	}
	deadline := time.Now().Add(tableLockWaitTimeout)
	for {
		m.gate.RLock()
		if m.count.Load() == 0 {
			return m.gate.RUnlock, nil
		}
		m.mu.Lock()
		blocked, err := m.blockedLocked(sess, tables)
		ch := m.changed
		m.mu.Unlock()
		if err != nil {
			m.gate.RUnlock()
			return nil, err
		}
		if !blocked {
			return m.gate.RUnlock, nil
		}
		m.gate.RUnlock()
		timer := time.NewTimer(time.Until(deadline))
		select {
		case <-ch:
			timer.Stop()
		case <-timer.C:
			return nil, ErrTableLockWaitTimeout
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
	}
}

// blockedLocked reports whether another session's lock keeps sess from
// writing tables, or an error when sess holds one of them READ-locked.
func (m *tableLockManager) blockedLocked(sess *Session, tables []string) (bool, error) {
	if own, ok := m.held[sess]; ok && sess != nil {
		for _, t := range tables {
			if write, locked := own.tables[strings.ToLower(t)]; locked && !write {
				return false, &ErrTableReadLocked{Table: t}
			}
		}
	}
	for holder, l := range m.held {
		if holder == sess && sess != nil {
			continue
		}
		if l.global {
			return true, nil
		}
		for _, t := range tables {
			if _, locked := l.tables[strings.ToLower(t)]; locked {
				return true, nil
			}
		}
	}
	return false, nil
}

// writtenTables lists the tables a statement writes.
func writtenTables(stmt query.Statement) []string {
	checks, _, _ := query.RequiredTableAccess(stmt)
	var out []string
	for _, c := range checks {
		if c.Action != "SELECT" {
			out = append(out, c.Table)
		}
	}
	return out
}

// tableWriteGateKey marks a context whose statement already passed the
// table locks, so nested statements do not wait on them again.
type tableWriteGateKey struct{}

// enterTableWrite waits until the statement may write the tables it
// writes (a COMMIT: those of its pending writes) and returns the function
// that ends the write.
func (db *DB) enterTableWrite(ctx context.Context, stmt query.Statement) (context.Context, func(), error) {
	if ctx.Value(tableWriteGateKey{}) != nil {
		return ctx, func() {}, nil
	}
	var tables []string
	switch stmt.(type) {
	case *query.CommitStmt:
		if db.tableLocks.count.Load() > 0 {
			tables = db.catalog.PendingWriteTables()
		}
	case *query.LockTablesStmt, *query.SelectStmt, *query.UnionStmt, *query.SelectStmtWithCTE:
	default:
		tables = writtenTables(stmt)
	}
	done, err := db.tableLocks.enterWrite(ctx, sessionFrom(ctx), tables)
	if err != nil {
		return ctx, nil, err
	}
	return context.WithValue(ctx, tableWriteGateKey{}, true), done, nil
}

// executeLockTables runs LOCK TABLES, UNLOCK TABLES and FLUSH TABLES WITH
// READ LOCK for the session. LOCK TABLES commits an open transaction, as
// in MySQL. Without a session (the embedded API) they do nothing.
func (db *DB) executeLockTables(ctx context.Context, s *query.LockTablesStmt) (Result, error) {
	sess := sessionFrom(ctx)
	if sess == nil {
		return Result{}, nil
	}
	if s.Unlock {
		db.tableLocks.release(sess)
		return Result{}, nil
	}
	if db.catalog.IsTransactionActive() {
		if _, err := db.execute(ctx, "", &query.CommitStmt{}, nil); err != nil {
			return Result{}, err
		}
	}
	for _, t := range s.Tables {
		if _, err := db.catalog.GetTable(t.Name); err != nil {
			if _, verr := db.catalog.GetView(t.Name); verr != nil {
				return Result{}, err
			}
		}
	}
	db.tableLocks.lock(sess, s)
	return Result{}, nil
}
