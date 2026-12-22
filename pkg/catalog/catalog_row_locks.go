package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/metrics"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// Row locks: writers wait instead of failing at COMMIT.
//
// Transactions buffer their writes and validate them at COMMIT, so two
// transactions updating one row both ran to COMMIT and the second failed
// with a conflict (MySQL 1213); sysbench oltp_read_write at 16 threads
// saw 30 such errors a second. MySQL makes the second UPDATE wait for the
// first transaction's row lock and then read the row it committed.
//
// A buffered write to a table row (appendPendingWriteTs) now takes an
// exclusive lock on the row's (tree, key), held until the transaction
// commits (after its rows are applied) or rolls back. Statements take
// locks only while the engine has marked them (MarkStatement), because a
// statement that finds a row locked by another transaction does not wait
// where it is: it returns a *RowLockWait, the engine rolls the statement
// back to its mark (RollbackStatement, keeping the locks it holds), waits
// for the owner with no catalog lock held (WaitRowLock) and runs the
// statement again. Waiting inside the statement would hold c.mu and
// forUpdateMu shared; a DDL queued for them then blocks the owner's COMMIT
// and nothing moves until the wait times out.
//
// A statement that read a row before locking it may have read a version
// another transaction committed over in between; COMMIT validation would
// fail it. When the lock is taken and the row differs from what this
// statement read, the statement is re-run the same way, without waiting.
//
// Waits form a graph (waitsFor: waiter -> owner, one edge per waiting
// transaction); a wait that would close a cycle fails with ErrDeadlock,
// and a wait longer than the lock wait timeout with ErrLockWaitTimeout.

// ErrDeadlock is returned when waiting for a row lock would deadlock. It
// wraps txn.ErrConflict, so clients see MySQL error 1213; the statement
// is rolled back and the transaction should be retried.
var ErrDeadlock = fmt.Errorf("%w: deadlock found when trying to get lock; try restarting transaction", txn.ErrConflict)

// ErrLockWaitTimeout is returned when a row stays locked by another
// transaction longer than the lock wait timeout (MySQL error 1205).
var ErrLockWaitTimeout = errors.New("lock wait timeout exceeded; try restarting transaction")

// DefaultRowLockWaitTimeout is MySQL's innodb_lock_wait_timeout default.
const DefaultRowLockWaitTimeout = 50 * time.Second

// maxStatementRestarts bounds how often one statement is re-run for row
// locks. Every re-run follows a finished owner or a newer committed row.
const maxStatementRestarts = 1000

const rowLockShardCount = 64

type rowLock struct {
	owner uint64 // lock owner ID of the exclusive holder; 0 if none
	// shared lists the owners holding the lock shared (SELECT ... FOR
	// SHARE): compatible with each other, not with an exclusive holder.
	shared []uint64
	// done is closed when the owner releases the lock. It is made by the
	// first waiter (under the shard lock): most locks are never waited
	// for, and a channel per locked row was ~100 bytes of every row a
	// large transaction wrote.
	done chan struct{}
	// val is the row the exclusive holder's latest write of the key
	// stores (nil for a lock taken by a read): value locks look at it
	// (catalog_gap_locks.go, registerPredicate).
	val []byte
}

type rowLockShard struct {
	mu    sync.Mutex
	locks map[string]rowLock
	// peak is the most locks the map has held since it was made: a map
	// keeps its buckets when entries are deleted, so a shard that held a
	// large transaction's locks drops the map once it is empty again.
	peak int
}

// rowLockTable is the catalog's row lock state.
type rowLockTable struct {
	shards [rowLockShardCount]rowLockShard

	graphMu  sync.Mutex
	waitsFor map[uint64]uint64

	// spaces are the lock spaces held whole (catalog_row_lock_escalation.go).
	spaces spaceLocks

	// ownerSeq numbers transactions that take row locks. Catalog
	// transaction IDs cannot identify owners: Tx uses the transaction
	// manager's IDs and autocommit statements the engine's, and the two
	// overlap.
	ownerSeq atomic.Uint64

	timeoutNanos int64 // accessed under graphMu; 0 = default

	// gaps are the gap locks (catalog_gap_locks.go).
	gaps gapTable

	// Wait statistics (RowLockStats): MySQL's Innodb_row_lock_* and
	// Innodb_deadlocks.
	waitCount, waitNanos, waitMaxNanos, waiting, deadlocks atomic.Int64
}

// RowLockWait is returned by a statement that must wait for (or, with a
// nil owner, simply re-read) a row before it can write it. The engine
// handles it: RollbackStatement, WaitRowLock, run the statement again.
type RowLockWait struct {
	owner  uint64
	waiter uint64
	done   <-chan struct{}
	table  string
	// direct: wait for the direct autocommit writes in flight
	// (catalog_direct_write_locks.go), not for a lock.
	direct bool
}

func (w *RowLockWait) Error() string {
	if w.owner == 0 {
		return fmt.Sprintf("row of %s changed after it was read; statement must be re-run", w.table)
	}
	return fmt.Sprintf("%s is locked by another transaction", w.table)
}

var closedDone = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// statementMark is the transaction's state when the engine started the
// current statement.
type statementMark struct {
	active  bool
	undoPos int
	pwPos   int
	readPos int
	// gaps: the statement takes gap locks (MarkStatementGapLocks).
	gaps bool
}

// StatementMark identifies the start of a statement for RollbackStatement.
type StatementMark struct {
	statementMark
	ok bool
}

func rowLockKey(tree, key string) string {
	return tree + "\x00" + key
}

func (t *rowLockTable) shard(k string) *rowLockShard {
	var h uint32 = 2166136261
	for i := 0; i < len(k); i++ {
		h ^= uint32(k[i])
		h *= 16777619
	}
	return &t.shards[h%rowLockShardCount]
}

// SetRowLockWaitTimeout sets how long a statement waits for a row lock;
// <= 0 restores DefaultRowLockWaitTimeout.
func (c *Catalog) SetRowLockWaitTimeout(d time.Duration) {
	c.rowLocks.graphMu.Lock()
	c.rowLocks.timeoutNanos = int64(d)
	c.rowLocks.graphMu.Unlock()
}

// MarkStatement starts a statement of the calling goroutine's transaction
// that takes row locks; EndStatement ends it. With no active transaction
// the mark is empty and RollbackStatement does nothing.
func (c *Catalog) MarkStatement() StatementMark {
	ts := c.getCurrentTxn()
	if ts == nil || !ts.txnActive {
		return StatementMark{}
	}
	ts.stmt = statementMark{
		active:  true,
		undoPos: len(ts.undoLog),
		pwPos:   ts.pendingLen(),
		readPos: len(ts.readOrder),
		gaps:    ts.gapTxn,
	}
	return StatementMark{statementMark: ts.stmt, ok: true}
}

// EndStatement ends the statement MarkStatement started.
func (c *Catalog) EndStatement() {
	if ts := c.getCurrentTxn(); ts != nil {
		ts.stmt.active = false
	}
}

// lockRow takes the lock of row key of tree for the statement's
// transaction. acquired reports a lock taken now (not already held, and
// the statement takes locks); a lock held by another transaction returns
// a *RowLockWait.
func (c *Catalog) lockRow(ts *catalogTxnState, tree, key string) (acquired bool, err error) {
	return c.lockRowMode(ts, tree, key, false)
}

// lockRowMode is lockRow for an exclusive lock or, with shared, a shared
// one (SELECT ... FOR SHARE): shared locks of several transactions are
// compatible; an exclusive lock waits for every other holder, and a
// transaction holding the only shared lock upgrades it.
func (c *Catalog) lockRowMode(ts *catalogTxnState, tree, key string, shared bool) (acquired bool, err error) {
	if ts == nil || !ts.stmt.active || !ts.txnActive {
		return false, nil
	}
	me, w := c.lockOwnerOf(ts)
	if w != nil {
		return false, w
	}
	// A lock space another transaction holds whole is waited for.
	if w := c.spaceWait(tree, me, shared); w != nil {
		return false, w
	}
	k := rowLockKey(tree, key)
	if _, held := ts.rowLockSet[k]; held {
		return false, nil // exclusive covers both
	}
	if _, held := ts.sharedLockSet[k]; held && shared {
		return false, nil
	}
	// Held whole by this transaction (in a mode covering this lock): only
	// another holder of the row (locked before) is waited for; no entry
	// is made.
	spaceExclusive, wholeSpace := ts.spaceLocks[tree]
	wholeSpace = wholeSpace && (spaceExclusive || shared)
	sh := c.rowLocks.shard(k)
	sh.mu.Lock()
	l, locked := sh.locks[k]
	if locked {
		blocker := uint64(0)
		switch {
		case l.owner != 0 && l.owner != me:
			blocker = l.owner
		case !shared:
			blocker = otherSharer(l.shared, me)
		}
		if blocker != 0 {
			if l.done == nil {
				l.done = make(chan struct{})
				sh.locks[k] = l
			}
			sh.mu.Unlock()
			return false, &RowLockWait{owner: blocker, waiter: me, done: l.done, table: lockSpaceName(tree)}
		}
		if l.owner == me { // not in rowLockSet: should not happen
			sh.mu.Unlock()
			return false, nil
		}
		if wholeSpace {
			sh.mu.Unlock()
			return true, nil
		}
		if shared {
			l.shared = append(l.shared, me)
		} else {
			l.owner = me // upgrade: no other holder
		}
		sh.locks[k] = l
		sh.mu.Unlock()
		ts.noteRowLock(k, shared)
		return c.recheckSpace(ts, tree, k, shared)
	}
	if wholeSpace {
		sh.mu.Unlock()
		return true, nil
	}
	if sh.locks == nil {
		sh.locks = make(map[string]rowLock)
	}
	if shared {
		sh.locks[k] = rowLock{shared: []uint64{me}}
	} else {
		sh.locks[k] = rowLock{owner: me}
	}
	if n := len(sh.locks); n > sh.peak {
		sh.peak = n
	}
	sh.mu.Unlock()
	ts.noteRowLock(k, shared)
	if !shared {
		c.noteExclusiveRowLock(ts, tree)
	}
	return c.recheckSpace(ts, tree, k, shared)
}

// recheckSpace looks again, after ts took the lock of k, for a
// transaction holding tree whole: one may have taken it between the
// check before the lock and the lock, and its scan of the row locks
// (lockSpace) then missed this one. The lock is given back and the
// statement waits.
func (c *Catalog) recheckSpace(ts *catalogTxnState, tree, k string, shared bool) (bool, error) {
	if c.rowLocks.spaces.count.Load() == 0 {
		return true, nil
	}
	if w := c.spaceWait(tree, ts.lockOwner, shared); w != nil {
		c.undoRowLock(ts, tree, k, shared)
		return false, w
	}
	return true, nil
}

// undoRowLock gives back the lock of k (a row of tree) that ts has just
// taken in mode shared; an exclusive lock upgraded from a shared one
// stays shared.
func (c *Catalog) undoRowLock(ts *catalogTxnState, tree, k string, shared bool) {
	sh := c.rowLocks.shard(k)
	sh.mu.Lock()
	if l, ok := sh.locks[k]; ok {
		if shared {
			l.shared = withoutOwner(l.shared, ts.lockOwner)
		} else if l.owner == ts.lockOwner {
			l.owner, l.val = 0, nil
		}
		c.rowLocks.storeOrDrop(sh, k, l)
	}
	sh.mu.Unlock()
	if shared {
		delete(ts.sharedLockSet, k)
		return
	}
	delete(ts.rowLockSet, k)
	if n := ts.spaceLockCounts[tree]; n > 0 {
		ts.spaceLockCounts[tree] = n - 1
	}
}

// otherSharer is a shared holder other than me, or 0.
func otherSharer(shared []uint64, me uint64) uint64 {
	for _, o := range shared {
		if o != me {
			return o
		}
	}
	return 0
}

// noteRowLock records a lock the transaction took (released at its end).
func (ts *catalogTxnState) noteRowLock(k string, shared bool) {
	if shared {
		if ts.sharedLockSet == nil {
			ts.sharedLockSet = make(map[string]struct{})
		}
		ts.sharedLockSet[k] = struct{}{}
		return
	}
	if ts.rowLockSet == nil {
		ts.rowLockSet = make(map[string]struct{})
	}
	ts.rowLockSet[k] = struct{}{}
}

// lockRowForWrite takes the row lock of a buffered write. See the file
// comment.
func (c *Catalog) lockRowForWrite(ts *catalogTxnState, pw *PendingWrite) error {
	// UNIQUE index values: a concurrent writer of the same value waits for
	// this transaction and, re-run, sees its committed row as a duplicate
	// (1062 at the statement, not a conflict at COMMIT).
	for i := range pw.IndexUpdates {
		if u := &pw.IndexUpdates[i]; u.Unique {
			if _, err := c.lockRow(ts, uniqueIndexLockTree(u.IndexName), u.Key); err != nil {
				return err
			}
		}
	}
	// An insert waits for other transactions' gap locks
	// (catalog_gap_locks.go).
	acquired, err := c.lockGapWrite(ts, pw)
	if err != nil || !acquired {
		return err
	}

	// Was the row read by this statement before another transaction
	// committed a newer version (and released its lock)?
	wk := txn.WriteKey{TreeName: pw.TreeName, Key: pw.Key}
	var read readSig
	var wasRead, ownRead bool
	if pw.hasRead {
		// The statement writing the row read it just before (readOnWrite).
		read, wasRead, ownRead = pw.read, true, true
	} else {
		read, wasRead = ts.readValues[wk]
	}
	if !wasRead && pw.readAbsent {
		// The write's own INSERT just read the key absent.
		read, wasRead, ownRead = readSig{}, true, true
	}
	if !wasRead {
		return nil
	}
	tree := ts.treeCache[pw.TreeName]
	if tree == nil {
		tree = c.tableTrees[pw.TreeName]
	}
	if tree == nil {
		return nil
	}
	current, err := readCommitValidationValue(tree, pw.TreeName, pw.Key)
	if err != nil || read.same(current) {
		return nil
	}
	if !ownRead && !readInCurrentStatement(ts, wk) {
		return nil // an earlier statement's read: COMMIT reports the conflict
	}
	return &RowLockWait{done: closedDone, table: logicalTreeName(pw.TreeName)}
}

// lockSpaceName names a lock space in messages: a table, or the unique
// index or column whose values it locks.
func lockSpaceName(tree string) string {
	switch {
	case strings.HasPrefix(tree, "\x01uidx:"):
		return "unique index " + strings.TrimPrefix(tree, "\x01uidx:")
	case strings.HasPrefix(tree, "\x00unique:"):
		return "unique column " + strings.TrimPrefix(tree, "\x00unique:")
	}
	return logicalTreeName(tree)
}

// uniqueIndexLockTree names the lock space of a UNIQUE index's values.
func uniqueIndexLockTree(index string) string {
	return "\x01uidx:" + index
}

// lockUniqueColumnValue locks the value a row claims in a UNIQUE column
// (without a unique index), before the statement checks it for duplicates:
// a concurrent transaction claiming the same value has then either
// committed (and the check sees its row) or holds the lock (and this
// statement waits for it). The key is the one COMMIT validation locks.
func (c *Catalog) lockUniqueColumnValue(ts *catalogTxnState, table, column string, v interface{}) error {
	if ts == nil || !ts.stmt.active {
		return nil
	}
	_, err := c.lockRow(ts, uniqueColumnLockTree(logicalTreeName(table), column), typeTaggedKey(v))
	return err
}

// readInCurrentStatement reports whether wk was first read after the
// statement mark. Only called for a stale read, which is rare.
func readInCurrentStatement(ts *catalogTxnState, wk txn.WriteKey) bool {
	pos := ts.stmt.readPos
	if pos < 0 || pos > len(ts.readOrder) {
		return false
	}
	for i := len(ts.readOrder) - 1; i >= pos; i-- {
		if ts.readOrder[i] == wk {
			return true
		}
	}
	return false
}

// releaseRowLocks releases every row lock ts holds and wakes the waiters.
func (c *Catalog) releaseRowLocks(ts *catalogTxnState) {
	c.releaseGapLocks(ts)
	c.releaseSharedRowLocks(ts)
	c.releaseSpaceLocks(ts)
	if len(ts.rowLockSet) == 0 {
		return
	}
	for k := range ts.rowLockSet {
		sh := c.rowLocks.shard(k)
		sh.mu.Lock()
		if l, locked := sh.locks[k]; locked && l.owner == ts.lockOwner {
			l.owner, l.val = 0, nil
			l.shared = withoutOwner(l.shared, ts.lockOwner)
			c.rowLocks.storeOrDrop(sh, k, l)
		}
		sh.mu.Unlock()
	}
	// A map keeps its buckets when cleared: drop a large one rather than
	// keep it in the pooled transaction state.
	if len(ts.rowLockSet) > maxReusedTxnEntries {
		ts.rowLockSet = nil
	} else {
		clear(ts.rowLockSet)
	}
}

// RollbackStatement undoes what the current statement did since mark:
// its buffered writes, undo entries and the reads it recorded first. Row
// locks it took are kept, as MySQL keeps the locks of a rolled-back
// statement.
func (c *Catalog) RollbackStatement(m StatementMark) error {
	if !m.ok {
		return nil
	}
	ts := c.getCurrentTxn()
	if ts == nil || !ts.txnActive {
		return nil
	}
	if err := c.rollbackToPositions(ts, m.undoPos, m.pwPos, m.readPos, "rollback statement"); err != nil {
		return err
	}
	// Reads first made by the statement: its re-run reads the rows again,
	// and a stale value kept here (first read wins) would fail COMMIT.
	if m.readPos < len(ts.readOrder) {
		for _, wk := range ts.readOrder[m.readPos:] {
			delete(ts.readValues, wk) // the manager reads versions from here (EachRead)
		}
		ts.readOrder = ts.readOrder[:m.readPos]
	}
	ts.stmt = m.statementMark
	return nil
}

// FailedStatement is called by the engine when a statement it marked
// failed inside a transaction. The statement paths drop their own
// buffered writes on error (truncating pendingWrites); COMMIT logs the
// writes that remain (the manager reads them through WriteSource), so a
// row of the failed statement is never replayed after a crash and there
// is nothing more to undo here.
func (c *Catalog) FailedStatement() {}

// WaitRowLock waits until the lock w reported is released, the statement's
// context ends, the wait would deadlock (ErrDeadlock) or it times out
// (ErrLockWaitTimeout). Call it with no catalog lock held.
func (c *Catalog) WaitRowLock(ctx context.Context, w *RowLockWait) error {
	t := &c.rowLocks
	t.graphMu.Lock()
	timeout := time.Duration(t.timeoutNanos)
	if timeout <= 0 {
		timeout = DefaultRowLockWaitTimeout
	}
	if d, ok := ctx.Value(lockWaitTimeoutKey{}).(time.Duration); ok {
		timeout = d // the session's innodb_lock_wait_timeout
	}
	if w.direct {
		t.graphMu.Unlock()
		return c.waitDirectWrites(ctx, timeout)
	}
	if w.owner != 0 && w.waiter != 0 {
		// Each waiting transaction waits for one owner, so the graph from
		// the owner is a chain; reaching the waiter closes a cycle.
		for cur, steps := w.owner, 0; steps <= len(t.waitsFor); steps++ {
			next, waiting := t.waitsFor[cur]
			if !waiting {
				break
			}
			if next == w.waiter {
				t.graphMu.Unlock()
				t.deadlocks.Add(1)
				// The server's /transaction-metrics and Prometheus counters
				// read these; the txn lock manager that fed them is unused.
				metrics.GetTransactionMetrics().RecordDeadlock()
				return ErrDeadlock
			}
			cur = next
		}
		if t.waitsFor == nil {
			t.waitsFor = make(map[uint64]uint64)
		}
		t.waitsFor[w.waiter] = w.owner
		defer func() {
			t.graphMu.Lock()
			delete(t.waitsFor, w.waiter)
			t.graphMu.Unlock()
		}()
	}
	t.graphMu.Unlock()

	select {
	case <-w.done:
		return nil
	default:
	}
	t.waitCount.Add(1)
	t.waiting.Add(1)
	start := time.Now()
	defer func() {
		d := time.Since(start).Nanoseconds()
		t.waiting.Add(-1)
		t.waitNanos.Add(d)
		for {
			m := t.waitMaxNanos.Load()
			if d <= m || t.waitMaxNanos.CompareAndSwap(m, d) {
				break
			}
		}
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-w.done:
		return nil
	case <-timer.C:
		metrics.GetTransactionMetrics().RecordLockTimeout()
		return fmt.Errorf("%w (%s)", ErrLockWaitTimeout, w.table)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RowLockRestartsExhausted is returned when a statement was re-run for
// row locks maxStatementRestarts times.
func RowLockRestartsExhausted(w *RowLockWait) error {
	return fmt.Errorf("%w: statement re-run %d times for row locks on %s", txn.ErrConflict, maxStatementRestarts, w.table)
}

// MaxStatementRestarts is the bound callers of WaitRowLock use.
func MaxStatementRestarts() int { return maxStatementRestarts }

type lockWaitTimeoutKey struct{}

// WithLockWaitTimeout gives the row lock waits of statements run with ctx
// the timeout d (a session's SET innodb_lock_wait_timeout), instead of
// the catalog's.
func WithLockWaitTimeout(ctx context.Context, d time.Duration) context.Context {
	return context.WithValue(ctx, lockWaitTimeoutKey{}, d)
}

// releaseSharedRowLocks releases the shared row locks ts holds.
func (c *Catalog) releaseSharedRowLocks(ts *catalogTxnState) {
	if len(ts.sharedLockSet) == 0 {
		return
	}
	for k := range ts.sharedLockSet {
		sh := c.rowLocks.shard(k)
		sh.mu.Lock()
		if l, locked := sh.locks[k]; locked {
			l.shared = withoutOwner(l.shared, ts.lockOwner)
			c.rowLocks.storeOrDrop(sh, k, l)
		}
		sh.mu.Unlock()
	}
	if len(ts.sharedLockSet) > maxReusedTxnEntries {
		ts.sharedLockSet = nil
	} else {
		clear(ts.sharedLockSet)
	}
}

// storeOrDrop stores lock l of key k after a holder released it, waking
// its waiters (they re-run and find what is left), or drops it when no one
// holds it. Called with sh.mu held.
func (t *rowLockTable) storeOrDrop(sh *rowLockShard, k string, l rowLock) {
	if l.done != nil {
		close(l.done)
		l.done = nil
	}
	if l.owner == 0 && len(l.shared) == 0 {
		delete(sh.locks, k)
		if len(sh.locks) == 0 && sh.peak > 256 {
			sh.locks, sh.peak = nil, 0
		}
		return
	}
	sh.locks[k] = l
}

// withoutOwner is shared without owner o.
func withoutOwner(shared []uint64, o uint64) []uint64 {
	out := shared[:0:0]
	for _, x := range shared {
		if x != o {
			out = append(out, x)
		}
	}
	return out
}

// RowLockStats reports the row lock waits as MySQL's status variables:
// Innodb_row_lock_waits (waits begun), Innodb_row_lock_time and _max (ms
// waited), _avg, Innodb_row_lock_current_waits and Innodb_deadlocks.
func (c *Catalog) RowLockStats() map[string]int64 {
	t := &c.rowLocks
	waits, total := t.waitCount.Load(), t.waitNanos.Load()
	avg := int64(0)
	if waits > 0 {
		avg = total / waits / int64(time.Millisecond)
	}
	return map[string]int64{
		"Innodb_row_lock_waits":         waits,
		"Innodb_row_lock_time":          total / int64(time.Millisecond),
		"Innodb_row_lock_time_avg":      avg,
		"Innodb_row_lock_time_max":      t.waitMaxNanos.Load() / int64(time.Millisecond),
		"Innodb_row_lock_current_waits": t.waiting.Load(),
		"Innodb_deadlocks":              t.deadlocks.Load(),
	}
}
