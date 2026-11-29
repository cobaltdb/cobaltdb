package catalog

import (
	"sync"
	"sync/atomic"
)

// Row lock escalation. Each row a transaction writes takes a row lock
// (catalog_row_locks.go), a map entry in a lock shard and in the
// transaction's lock set, ~280 bytes a row: a 500,000 row INSERT ...
// SELECT held 141 MB of locks until COMMIT. Once a transaction holds
// rowLockEscalation exclusive locks in one lock space (a table's tree, or
// the values of a unique index or column), it locks that space whole
// instead and takes no further row locks there:
//
//   - other transactions' row locks in the space (writes, SELECT ... FOR
//     UPDATE / FOR SHARE) wait for it like a row lock, through the same
//     wait graph, so deadlocks and lock wait timeouts are reported as
//     before;
//   - its own later writes there still wait for rows another transaction
//     locked before the escalation, but leave no entry.
//
// InnoDB keeps every row lock; the escalation trades the concurrency of
// other writers to the same table, during a transaction that writes more
// than rowLockEscalation of its rows, for memory that no longer grows
// with the transaction. Plain reads never lock and are not affected.

// rowLockEscalation is the number of exclusive row locks in one lock
// space after which a transaction locks the space whole.
var rowLockEscalation = 1 << 16

// SetRowLockEscalation sets rowLockEscalation (tests) and returns a
// function restoring it.
func SetRowLockEscalation(n int) func() {
	old := rowLockEscalation
	rowLockEscalation = n
	return func() { rowLockEscalation = old }
}

// spaceLock is a lock space held whole by one transaction.
type spaceLock struct {
	owner uint64
	done  chan struct{} // made by the first waiter, closed on release
}

// spaceLocks are the escalated lock spaces.
type spaceLocks struct {
	mu    sync.Mutex
	held  map[string]*spaceLock
	count atomic.Int32 // len(held), read without mu by spaceWait's fast path
}

// spaceWait returns the wait for space when another transaction holds it
// whole, else nil.
func (c *Catalog) spaceWait(space string, me uint64) *RowLockWait {
	s := &c.rowLocks.spaces
	if s.count.Load() == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	l := s.held[space]
	if l == nil || l.owner == me {
		return nil
	}
	if l.done == nil {
		l.done = make(chan struct{})
	}
	return &RowLockWait{owner: l.owner, waiter: me, done: l.done, table: lockSpaceName(space)}
}

// noteExclusiveRowLock counts an exclusive row lock ts took in space and
// escalates once it holds rowLockEscalation of them there.
func (c *Catalog) noteExclusiveRowLock(ts *catalogTxnState, space string) {
	if ts.spaceLockCounts == nil {
		ts.spaceLockCounts = make(map[string]int)
	}
	n := ts.spaceLockCounts[space] + 1
	ts.spaceLockCounts[space] = n
	if n != rowLockEscalation {
		return
	}
	s := &c.rowLocks.spaces
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.held[space] != nil {
		return // another transaction holds it: this one's next lock waits
	}
	if s.held == nil {
		s.held = make(map[string]*spaceLock)
	}
	s.held[space] = &spaceLock{owner: ts.lockOwner}
	s.count.Add(1)
	if ts.spaceLocks == nil {
		ts.spaceLocks = make(map[string]struct{})
	}
	ts.spaceLocks[space] = struct{}{}
}

// releaseSpaceLocks releases the lock spaces ts holds whole.
func (c *Catalog) releaseSpaceLocks(ts *catalogTxnState) {
	if len(ts.spaceLocks) > 0 {
		s := &c.rowLocks.spaces
		s.mu.Lock()
		for space := range ts.spaceLocks {
			if l := s.held[space]; l != nil && l.owner == ts.lockOwner {
				delete(s.held, space)
				s.count.Add(-1)
				if l.done != nil {
					close(l.done)
				}
			}
		}
		s.mu.Unlock()
		clear(ts.spaceLocks)
	}
	clear(ts.spaceLockCounts)
}

// RowLocksHeld is the number of row lock entries all transactions hold
// (escalated lock spaces count once each).
func (c *Catalog) RowLocksHeld() int {
	n := 0
	for i := range c.rowLocks.shards {
		sh := &c.rowLocks.shards[i]
		sh.mu.Lock()
		n += len(sh.locks)
		sh.mu.Unlock()
	}
	return n + int(c.rowLocks.spaces.count.Load())
}
