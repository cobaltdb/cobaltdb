package catalog

import (
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// Read snapshots: a view of tables as of one moment (btree.SnapshotSet over
// their table and index trees) taken while no commit is applied to them.
// A read bound to one (ReadSnapshot.Bind) sees every commit made before the
// snapshot and none after, however long it runs, without copying tables or
// holding writes back: writes record the values they replace while the
// snapshot is open (pkg/btree/snapshot.go). Used for reads that a commit
// disturbed (statement consistency) and for transactions started WITH
// CONSISTENT SNAPSHOT (repeatable reads, mysqldump --single-transaction).

// readSnapshotWait bounds the wait for a moment with no apply running.
const readSnapshotWait = 2 * time.Second

// ReadSnapshot is a set of table snapshots.
type ReadSnapshot struct {
	set *btree.SnapshotSet
	// schemaSeq is Catalog.schemaSeq when the snapshot was taken: tables
	// defined later are not in it (catalog_read_view.go).
	schemaSeq uint64
}

// Bind makes the calling goroutine's reads use the snapshot until the
// returned function is called.
func (r *ReadSnapshot) Bind() func() { return r.set.Bind() }

// Release closes the snapshot.
func (r *ReadSnapshot) Release() { r.set.Release() }

// BeginReadSnapshot snapshots the tables named (lower-case, as ReadTables
// returns them; "" entries are ignored), or every table when tables is
// nil. ok is false when a tree cannot be snapshotted (a tree with a memory
// limit, a foreign or temporary table) or applies did not pause in time.
func (c *Catalog) BeginReadSnapshot(tables []string) (*ReadSnapshot, bool) {
	seq := c.schemaSeq.Load()
	trees, guards, ok := c.snapshotTrees(tables)
	if !ok {
		return nil, false
	}
	release, held := c.holdGuards(guards, readSnapshotWait)
	if !held {
		return nil, false
	}
	set, err := btree.BeginSnapshots(trees)
	release()
	if err != nil {
		return nil, false
	}
	return &ReadSnapshot{set: set, schemaSeq: seq}, true
}

// snapshotTrees lists the trees holding tables' rows and index entries,
// and the guard names covering them.
func (c *Catalog) snapshotTrees(tables []string) ([]*btree.BTree, []string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var defs []*TableDef
	if tables == nil {
		for _, t := range c.tables {
			defs = append(defs, t)
		}
	} else {
		byLower := make(map[string]*TableDef, len(c.tables))
		for name, t := range c.tables {
			byLower[strings.ToLower(name)] = t
		}
		for _, name := range tables {
			if name == "" {
				continue
			}
			t, ok := byLower[strings.ToLower(name)]
			if !ok {
				return nil, nil, false
			}
			defs = append(defs, t)
		}
	}
	var trees []*btree.BTree
	add := func(tree btree.TreeStore) bool {
		bt, ok := tree.(*btree.BTree)
		if ok {
			trees = append(trees, bt)
		}
		return ok
	}
	guards := []string{""}
	inSet := make(map[string]bool, len(defs))
	for _, t := range defs {
		if t.Type == "foreign" {
			return nil, nil, false
		}
		inSet[t.Name] = true
		guards = append(guards, strings.ToLower(t.Name))
		names := []string{t.Name}
		if t.Partition != nil {
			names = t.getPartitionTreeNames()
		}
		for _, n := range names {
			if tree, ok := c.tableTrees[n]; ok && !add(tree) {
				return nil, nil, false
			}
		}
	}
	for name, idx := range c.indexes {
		if !inSet[idx.TableName] {
			continue
		}
		if tree, ok := c.indexTrees[name]; ok && !add(tree) {
			return nil, nil, false
		}
	}
	return trees, guards, true
}

// holdGuards waits until no write is applied through any of the named
// guards, then registers as their reader (applies wait for readers), and
// returns the release function; false after wait.
func (c *Catalog) holdGuards(names []string, wait time.Duration) (func(), bool) {
	guards := make([]*applyGuard, len(names))
	for i, n := range names {
		guards[i] = c.applyGuardFor(n)
	}
	idle := func() bool {
		for _, g := range guards {
			if g.active.Load() != 0 {
				return false
			}
		}
		return true
	}
	deadline := time.Now().Add(wait)
	for spin := 0; ; spin++ {
		if idle() {
			for _, g := range guards {
				g.readers.Add(1)
			}
			if idle() {
				return func() {
					for _, g := range guards {
						g.readers.Add(-1)
					}
				}, true
			}
			for _, g := range guards {
				g.readers.Add(-1)
			}
		}
		if time.Now().After(deadline) {
			return nil, false
		}
		if spin >= 50 {
			time.Sleep(20 * time.Microsecond)
		}
	}
}

// SetTransactionSnapshot gives the calling goroutine's transaction a read
// snapshot, released when the transaction ends.
func (c *Catalog) SetTransactionSnapshot(r *ReadSnapshot) bool {
	ts := c.getCurrentTxn()
	if ts == nil {
		return false
	}
	if ts.readSnapshot != nil {
		ts.readSnapshot.Release()
	}
	ts.readSnapshot = r
	return true
}

// TransactionSnapshot returns the read snapshot of the calling goroutine's
// transaction, or nil.
func (c *Catalog) TransactionSnapshot() *ReadSnapshot {
	if ts := c.getCurrentTxn(); ts != nil {
		return ts.readSnapshot
	}
	return nil
}
