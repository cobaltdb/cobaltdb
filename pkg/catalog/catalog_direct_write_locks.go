package catalog

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Direct autocommit writes and row locks.
//
// Without a WAL (:memory: databases) an autocommit INSERT, UPDATE or
// DELETE writes the trees directly under autocommitWriteMu and takes no
// row locks, so it did not wait for rows another transaction locked
// (SELECT ... FOR UPDATE/SHARE, SERIALIZABLE reads, buffered writes, gap
// locks): it wrote at once and the holder's COMMIT failed with a
// conflict, where InnoDB makes the autocommit statement wait. The engine
// runs such a statement as an implicit transaction taking row locks
// instead while some transaction holds locks (DirectWritesBlocked), and a
// direct write that starts anyway refuses with ErrDirectWriteLocked,
// which the engine answers the same way.
//
// The race between a direct write starting and a transaction taking its
// first lock is closed by two orders: a direct write enters directWrites
// shared and then reads lockHolders; a transaction counts itself in
// lockHolders at its first lock and then tries to take directWrites
// exclusively. Either the write sees the holder and refuses, or the
// transaction sees the write in flight and its statement waits for the
// direct writes to end (RowLockWait with direct set) and runs again,
// reading what they wrote.

// directWriteGate is the state above.
type directWriteGate struct {
	writes  sync.RWMutex
	holders atomic.Int64
}

// ErrDirectWriteLocked is returned by a direct autocommit write that
// started while a transaction holds row locks: run it again as an
// implicit transaction that takes row locks.
var ErrDirectWriteLocked = errors.New("rows may be locked by another transaction: run the write in a transaction")

// DirectWritesBlocked reports whether a direct autocommit write would
// refuse now (some transaction holds row locks).
func (c *Catalog) DirectWritesBlocked() bool {
	return c.wal == nil && c.directGate.holders.Load() > 0
}

// enterDirectWrite starts a direct autocommit write; the returned
// function ends it. It fails with ErrDirectWriteLocked while a
// transaction holds row locks. Called before c.mu is taken.
func (c *Catalog) enterDirectWrite() (func(), error) {
	if c.wal != nil {
		return func() {}, nil
	}
	g := &c.directGate
	g.writes.RLock()
	if g.holders.Load() > 0 {
		g.writes.RUnlock()
		return nil, ErrDirectWriteLocked
	}
	return g.writes.RUnlock, nil
}

// lockOwnerOf is ts's lock owner ID, assigned at its first lock. On a
// database without a WAL the first lock also counts ts as a lock holder,
// and a direct write in flight then makes the statement wait for it (the
// returned wait) and run again.
func (c *Catalog) lockOwnerOf(ts *catalogTxnState) (uint64, *RowLockWait) {
	if ts.lockOwner != 0 {
		return ts.lockOwner, nil
	}
	ts.lockOwner = c.rowLocks.ownerSeq.Add(1)
	if c.wal != nil {
		return ts.lockOwner, nil
	}
	g := &c.directGate
	g.holders.Add(1)
	ts.lockHolder = true
	if !g.writes.TryLock() {
		return ts.lockOwner, &RowLockWait{waiter: ts.lockOwner, direct: true, table: "a direct write"}
	}
	g.writes.Unlock()
	return ts.lockOwner, nil
}

// leaveLockHolders uncounts ts once its locks are released.
func (c *Catalog) leaveLockHolders(ts *catalogTxnState) {
	if ts.lockHolder {
		ts.lockHolder = false
		c.directGate.holders.Add(-1)
	}
}

// waitDirectWrites waits until no direct write is in flight. New direct
// writes refuse meanwhile (the waiter is counted as a lock holder), so
// only the ones that started before have to end; they wait for no
// transaction.
func (c *Catalog) waitDirectWrites(ctx context.Context, timeout time.Duration) error {
	g := &c.directGate
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	pause := 50 * time.Microsecond
	for !g.writes.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return ErrLockWaitTimeout
		case <-time.After(pause):
		}
		if pause < 2*time.Millisecond {
			pause *= 2
		}
	}
	g.writes.Unlock()
	return nil
}
