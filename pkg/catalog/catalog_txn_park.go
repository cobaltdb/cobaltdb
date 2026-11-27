package catalog

import (
	"errors"
	"sync"
)

// parkedTxns holds transactions no goroutine runs: an XA transaction
// after XA PREPARE, which MySQL detaches from its connection until an XA
// COMMIT or XA ROLLBACK from any connection. A parked transaction keeps
// its buffered writes and row locks.
type parkedTxns struct {
	mu sync.Mutex
	m  map[uint64]*catalogTxnState
}

// ErrNoTransaction: the goroutine runs no transaction to park.
var ErrNoTransaction = errors.New("no transaction in progress")

// ParkTransaction detaches the calling goroutine's transaction and returns
// its ID; UnparkTransaction binds it to a goroutine again.
func (c *Catalog) ParkTransaction() (uint64, error) {
	key := goroutineTxnKey(goroutineID())
	shard := &c.goroutineTxnShards[goroutineTxnShardIdx(key)]
	shard.mu.Lock()
	ts := shard.m[key]
	delete(shard.m, key)
	shard.mu.Unlock()
	if ts == nil {
		return 0, ErrNoTransaction
	}
	c.parked.mu.Lock()
	if c.parked.m == nil {
		c.parked.m = map[uint64]*catalogTxnState{}
	}
	c.parked.m[ts.txnID] = ts
	c.parked.mu.Unlock()
	return ts.txnID, nil
}

// UnparkTransaction makes the parked transaction txnID the calling
// goroutine's; false when none is parked under that ID.
func (c *Catalog) UnparkTransaction(txnID uint64) (bool, error) {
	if c.getGoroutineTxnState() != nil {
		return false, ErrGoroutineHasTransaction
	}
	c.parked.mu.Lock()
	ts := c.parked.m[txnID]
	delete(c.parked.m, txnID)
	c.parked.mu.Unlock()
	if ts == nil {
		return false, nil
	}
	c.registerGoroutineTxn(ts)
	return true, nil
}
