package catalog

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Row-based replication. A master's transactions record every write they
// make to a tree (btree.WriteObserver, through the goroutine's transaction
// state): rows and index entries alike, buffered writes applied at COMMIT,
// direct writes (foreign key actions) and their undo. After COMMIT the
// engine takes the record (TakeCommittedReplication) and ships it; a
// ROLLBACK drops it. A slave applies the record to the same trees
// (ApplyReplicatedCommit), so it holds what the master committed, not what
// re-running the statement would give: statement-based replication ran
// statements without their session (user variables, time_zone, sql_mode,
// temporary tables, LAST_INSERT_ID) and re-evaluated NOW(), UUID() and
// RAND() on the slave.

type replOp struct {
	tree    *btree.BTree
	key     string
	value   []byte
	deleted bool
}

type committedReplication struct {
	ops []replOp
}

// ReplicatedRowOp is one tree write of a committed transaction.
type ReplicatedRowOp struct {
	Tree    string // a table tree (table, or "table:partition") or an index
	Index   bool   // Tree names an index
	Key     string
	Value   []byte // nil when Deleted
	Deleted bool
}

// ReplicatedCommit is what one committed transaction wrote, in write
// order, with the AUTO_INCREMENT counters of the tables it wrote.
type ReplicatedCommit struct {
	Ops     []ReplicatedRowOp
	AutoInc map[string]int64
}

var (
	captureCatalogsMu sync.Mutex
	captureCatalogs   atomic.Pointer[[]*Catalog]
)

// SetReplicationCapture turns the recording of transactions' tree writes
// on (a row-based replication master) or off. Transactions begun before the
// change keep their setting.
func (c *Catalog) SetReplicationCapture(on bool) {
	c.replCapture.Store(on)
	captureCatalogsMu.Lock()
	defer captureCatalogsMu.Unlock()
	var list []*Catalog
	if cur := captureCatalogs.Load(); cur != nil {
		for _, other := range *cur {
			if other != c {
				list = append(list, other)
			}
		}
	}
	if on {
		list = append(list, c)
	}
	captureCatalogs.Store(&list)
	if len(list) > 0 {
		btree.SetWriteObserver(observeReplicatedWrite)
	} else {
		btree.SetWriteObserver(nil)
	}
}

// observeReplicatedWrite records a tree write in the writing goroutine's
// capturing transaction, if it has one.
func observeReplicatedWrite(t *btree.BTree, key string, value []byte, deleted bool) {
	list := captureCatalogs.Load()
	if list == nil {
		return
	}
	for _, c := range *list {
		ts := c.getGoroutineTxnState()
		if ts == nil || !ts.replCapturing || !ts.txnActive {
			continue
		}
		var v []byte
		if !deleted {
			v = append([]byte(nil), value...)
		}
		ts.replOps = append(ts.replOps, replOp{tree: t, key: key, value: v, deleted: deleted})
		return
	}
}

// stashCommittedReplication keeps ts's record for the engine, which takes
// it after the statement (TakeCommittedReplication). Called at COMMIT, on
// the committing goroutine.
func (c *Catalog) stashCommittedReplication(ts *catalogTxnState) {
	if len(ts.replOps) == 0 {
		return
	}
	key := goroutineTxnKey(goroutineID())
	if prev, ok := c.committedRepl.Load(key); ok {
		p := prev.(*committedReplication)
		p.ops = append(p.ops, ts.replOps...)
	} else {
		c.committedRepl.Store(key, &committedReplication{ops: ts.replOps})
	}
	ts.replOps = nil
}

// SetServerReadOnly makes @@read_only and @@super_read_only read 1, as on
// a MySQL replica (the engine refuses its sessions' writes).
func (c *Catalog) SetServerReadOnly(on bool) {
	c.serverReadOnly.Store(on)
}

// SuspendReplicationCapture stops recording the writes of transactions the
// calling goroutine begins until the returned function runs: a statement
// replicated by its text (DDL: an index build, a table rewrite) would
// record writes only to drop them.
func (c *Catalog) SuspendReplicationCapture() func() {
	key := goroutineTxnKey(goroutineID())
	c.replSuspended.Store(key, struct{}{})
	return func() { c.replSuspended.Delete(key) }
}

func (c *Catalog) replicationCaptureSuspended() bool {
	_, ok := c.replSuspended.Load(goroutineTxnKey(goroutineID()))
	return ok
}

// DiscardCommittedReplication drops the calling goroutine's committed
// record without shipping it (statements replicated by their text).
func (c *Catalog) DiscardCommittedReplication() {
	c.committedRepl.Delete(goroutineTxnKey(goroutineID()))
}

// TakeCommittedReplication returns and forgets what the transactions the
// calling goroutine committed since the last call wrote to table and
// index trees, by tree name; nil when nothing. Writes to other trees (the
// catalog's own) and to temporary tables are left out.
func (c *Catalog) TakeCommittedReplication() *ReplicatedCommit {
	v, ok := c.committedRepl.LoadAndDelete(goroutineTxnKey(goroutineID()))
	if !ok {
		return nil
	}
	ops := v.(*committedReplication).ops
	if len(ops) == 0 {
		return nil
	}
	type treeRef struct {
		name  string
		table string
		index bool
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	refs := make(map[*btree.BTree]treeRef, len(c.tableTrees)+len(c.indexTrees))
	for name, tree := range c.tableTrees {
		if bt, ok := tree.(*btree.BTree); ok {
			refs[bt] = treeRef{name: name, table: logicalTreeName(name)}
		}
	}
	for name, tree := range c.indexTrees {
		bt, ok := tree.(*btree.BTree)
		if !ok {
			continue
		}
		table := ""
		if idx := c.indexes[name]; idx != nil {
			table = idx.TableName
		}
		refs[bt] = treeRef{name: name, table: table, index: true}
	}
	out := &ReplicatedCommit{Ops: make([]ReplicatedRowOp, 0, len(ops))}
	tables := map[string]bool{}
	for _, op := range ops {
		ref, ok := refs[op.tree]
		if !ok {
			continue
		}
		if t := c.tables[ref.table]; t != nil && t.Temporary {
			continue // session-local, never replicated
		}
		out.Ops = append(out.Ops, ReplicatedRowOp{Tree: ref.name, Index: ref.index, Key: op.key, Value: op.value, Deleted: op.deleted})
		if ref.table != "" {
			tables[ref.table] = true
		}
	}
	if len(out.Ops) == 0 {
		return nil
	}
	for name := range tables {
		if t := c.tables[name]; t != nil {
			if seq := atomic.LoadInt64(&t.AutoIncSeq); seq > 0 {
				if out.AutoInc == nil {
					out.AutoInc = map[string]int64{}
				}
				out.AutoInc[name] = seq
			}
		}
	}
	return out
}

// ErrReplicatedTreeMissing reports a replicated write to a table or index
// this database does not have: the slave's schema differs from the master's.
var ErrReplicatedTreeMissing = errors.New("replicated write to a missing table or index")

// ApplyReplicatedCommit applies a master's committed writes (a slave). The
// table rows are logged to the WAL and synced first, so a crash after the
// slave records the entry applied keeps them (recovery rebuilds the
// indexes of the tables it replays); then every write goes to its tree, in
// order, with the tables' apply guards marked so readers see the commit
// whole. The AUTO_INCREMENT counters take the master's values.
func (c *Catalog) ApplyReplicatedCommit(commit *ReplicatedCommit) error {
	if commit == nil || len(commit.Ops) == 0 {
		return nil
	}
	c.forUpdateMu.Lock()
	defer c.forUpdateMu.Unlock()

	c.mu.RLock()
	trees := make([]btree.TreeStore, len(commit.Ops))
	var treeNames []string
	seenTree := map[string]bool{}
	for i, op := range commit.Ops {
		var tree btree.TreeStore
		if op.Index {
			tree = c.indexTrees[op.Tree]
		} else {
			tree = c.tableTrees[op.Tree]
		}
		if tree == nil {
			c.mu.RUnlock()
			return fmt.Errorf("%w: %s", ErrReplicatedTreeMissing, op.Tree)
		}
		trees[i] = tree
		name := op.Tree
		if op.Index {
			if idx := c.indexes[op.Tree]; idx != nil {
				name = idx.TableName
			}
		}
		if !seenTree[name] {
			seenTree[name] = true
			treeNames = append(treeNames, name)
		}
	}
	c.mu.RUnlock()

	for i := range c.commitMu {
		c.commitMu[i].Lock()
	}
	defer func() {
		for i := len(c.commitMu) - 1; i >= 0; i-- {
			c.commitMu[i].Unlock()
		}
	}()

	if c.wal != nil {
		// One batch and one durability wait: appending record by record
		// waited a group-commit fsync per row (a 1000-row INSERT took 10 s
		// to apply and the master dropped the lagging slave).
		txnID := c.nextReplicationTxnID()
		records := make([]*storage.WALRecord, 0, len(commit.Ops)+1)
		for _, op := range commit.Ops {
			if op.Index {
				continue
			}
			recType := storage.WALInsert
			var value []byte
			if op.Deleted {
				recType = storage.WALDelete
			} else {
				value = op.Value
			}
			data, err := encodeLogicalWALData(op.Tree, []byte(op.Key), value)
			if err != nil {
				return err
			}
			records = append(records, &storage.WALRecord{TxnID: txnID, Type: recType, Data: data})
		}
		records = append(records, &storage.WALRecord{TxnID: txnID, Type: storage.WALCommit})
		wait, err := c.wal.AppendBatchDeferred(records)
		if err != nil {
			return err
		}
		// Durable before the slave records the entry applied
		// (WaitReplicatedDurable): one fsync for a frame's entries, not
		// one each, or a slave applying serially fell behind a master
		// whose concurrent commits share their fsyncs.
		c.replDurableMu.Lock()
		c.replDurable = wait
		c.replDurableMu.Unlock()
	}

	done := c.beginApply(treeNames)
	defer done()
	for i, op := range commit.Ops {
		tree := trees[i]
		if op.Deleted {
			if err := tree.Delete([]byte(op.Key)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
				return fmt.Errorf("replication: delete from %s: %w", op.Tree, err)
			}
			continue
		}
		if err := tree.Put([]byte(op.Key), op.Value); err != nil {
			return fmt.Errorf("replication: write to %s: %w", op.Tree, err)
		}
	}
	for _, name := range treeNames {
		c.applyGuardFor(strings.ToLower(logicalTreeName(name))).commits.Add(1)
	}
	if len(commit.AutoInc) > 0 {
		c.mu.RLock()
		for name, seq := range commit.AutoInc {
			if t := c.tables[name]; t != nil {
				for {
					cur := atomic.LoadInt64(&t.AutoIncSeq)
					if seq <= cur || atomic.CompareAndSwapInt64(&t.AutoIncSeq, cur, seq) {
						break
					}
				}
			}
		}
		c.mu.RUnlock()
	}
	return nil
}

// WaitReplicatedDurable waits until the commits ApplyReplicatedCommit
// applied are durable (the WAL is append-ordered: waiting for the last
// one covers the others).
func (c *Catalog) WaitReplicatedDurable() error {
	c.replDurableMu.Lock()
	wait := c.replDurable
	c.replDurable = nil
	c.replDurableMu.Unlock()
	if wait == nil {
		return nil
	}
	return wait()
}

// nextReplicationTxnID is a WAL transaction ID for an applied replicated
// commit, apart from the IDs the transaction manager hands out.
func (c *Catalog) nextReplicationTxnID() uint64 {
	if c.replApplyTxn.Load() == 0 {
		c.replApplyTxn.CompareAndSwap(0, 1<<62|uint64(time.Now().UnixNano()&(1<<40-1))) // #nosec G115 -- masked to 40 bits
	}
	return c.replApplyTxn.Add(1)
}
