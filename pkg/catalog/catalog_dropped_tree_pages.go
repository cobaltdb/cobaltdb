package catalog

import (
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// Pages of a dropped table or index go back to the free list once nothing
// can still read the dropped trees. A committed DROP removes them from the
// catalog, but a statement that looked a tree up before the DROP may still
// be scanning it (a SELECT releases c.mu during its scan, a streamed result
// reads pages while it sends rows), a transaction that buffered writes to
// it applies them at COMMIT to the tree it cached, a read snapshot resolves
// keys in it, and VACUUM, ANALYZE and the open-time tombstone count read
// trees without the catalog lock. Freeing the pages at once would let a new
// table reuse them under those readers. They were reclaimed only at the
// next open, so a workload creating and dropping a staging table per
// request grew the file and the buffer pool by about 8 KiB a table until a
// restart.
//
// Readers are counted in two phases, as in sleepable RCU: every engine
// statement, every catalog transaction (from BEGIN to its end) and those
// background readers enter the current phase and leave it when done. A
// committed DROP queues its trees (waiting); when nothing is draining, the
// phase flips and the waiting trees drain: they are freed once the readers
// of the phase before the flip have all left. A reader entering after the
// flip cannot reach the trees: the DROP removed them from the catalog
// first, and the transaction that may still have cached one entered
// earlier. A long transaction holds back the reclaim of later drops, as a
// long transaction holds back InnoDB's purge.
//
// Only committed drops queue trees: a DROP inside a transaction keeps them
// on its undo entry (ROLLBACK restores them) and queues them at COMMIT
// (reclaimDroppedTreesOf); a DROP outside one queues them at once.
// Temporary tables are freed at DROP (discardTemporaryTreesLocked), and
// legacy in-memory trees, which own no pages of their own until flushed,
// are left to the next open, as is anything still queued at Close.
type treeReclaimer struct {
	phase   atomic.Uint32
	readers [2]paddedReaderCount
	pending atomic.Bool // waiting or draining holds trees

	mu       sync.Mutex
	stopped  bool // the catalog is closed or replaced: free nothing more
	waiting  []*btree.BTree
	draining []*btree.BTree
}

// paddedReaderCount keeps the two phases' counters on their own cache
// lines: every statement enters and leaves one.
type paddedReaderCount struct {
	n atomic.Int64
	_ [56]byte
}

// enter counts a reader in the current phase and returns the phase to
// leave.
func (r *treeReclaimer) enter() uint32 {
	for {
		p := r.phase.Load() & 1
		r.readers[p].n.Add(1)
		if r.phase.Load()&1 == p {
			return p
		}
		// The phase flipped between the load and the count: count in the
		// new one, so the old phase can drain.
		r.leave(p)
	}
}

// leave ends a reader of phase p; the last reader of a draining phase
// frees its trees.
func (r *treeReclaimer) leave(p uint32) {
	if r.readers[p&1].n.Add(-1) == 0 && r.pending.Load() {
		r.advance()
	}
}

// queue adds trees a committed drop removed from the catalog.
func (r *treeReclaimer) queue(trees []*btree.BTree) {
	if len(trees) == 0 {
		return
	}
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return
	}
	r.waiting = append(r.waiting, trees...)
	r.pending.Store(true)
	r.mu.Unlock()
	r.advance()
}

// stop drops the queue: the trees' pool is about to close or be replaced
// (a replica applying a snapshot reads its pages through a new pool), and
// the next open frees what the catalog no longer references.
func (r *treeReclaimer) stop() {
	r.mu.Lock()
	r.stopped = true
	r.waiting, r.draining = nil, nil
	r.pending.Store(false)
	r.mu.Unlock()
}

// advance frees the draining trees once their phase has no reader, and
// then starts the waiting ones draining.
func (r *treeReclaimer) advance() {
	var free []*btree.BTree
	r.mu.Lock()
	for {
		if len(r.draining) > 0 {
			if r.readers[(r.phase.Load()^1)&1].n.Load() != 0 {
				break
			}
			free = append(free, r.draining...)
			r.draining = nil
		}
		if len(r.waiting) == 0 {
			break
		}
		r.draining, r.waiting = r.waiting, nil
		r.phase.Add(1)
	}
	r.pending.Store(len(r.waiting) > 0 || len(r.draining) > 0)
	r.mu.Unlock()
	for _, t := range free {
		// The pages go back to the pool's free list; a failure leaves
		// them to the next open, which frees registered trees the
		// catalog does not reference.
		if btree.DiscardTree(t) == nil {
			droppedTreesReclaimed.Add(1)
		}
	}
}

// queued reports how many dropped trees wait for their readers (tests).
func (r *treeReclaimer) queued() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.waiting) + len(r.draining)
}

// droppedTreesReclaimed counts the dropped trees whose pages were freed
// while the database ran.
var droppedTreesReclaimed atomic.Int64

// DroppedTreesReclaimed returns how many trees of dropped tables and
// indexes had their pages freed while the database ran.
func DroppedTreesReclaimed() int64 { return droppedTreesReclaimed.Load() }

// DroppedTreesQueued returns how many dropped trees wait for statements
// or transactions that may still read them (tests).
func (c *Catalog) DroppedTreesQueued() int { return c.treeReclaim.queued() }

// StopTreeReclaim stops freeing dropped trees: called before the
// catalog's pool closes or the catalog is replaced. Trees still queued
// are freed by the next open.
func (c *Catalog) StopTreeReclaim() { c.treeReclaim.stop() }

// EnterTreeReader counts the caller as a reader of the catalog's trees
// until ExitTreeReader with the returned phase: trees dropped meanwhile
// keep their pages until it leaves. The engine calls it around every
// statement.
func (c *Catalog) EnterTreeReader() uint32 { return c.treeReclaim.enter() }

// ExitTreeReader ends a reader EnterTreeReader counted.
func (c *Catalog) ExitTreeReader(phase uint32) { c.treeReclaim.leave(phase) }

// reclaimableTree returns t when its pages can be freed after a drop: a
// paged tree (legacy trees keep no pages of their own between flushes).
func reclaimableTree(t btree.TreeStore) *btree.BTree {
	if bt, ok := t.(*btree.BTree); ok && bt != nil && bt.IsPaged() {
		return bt
	}
	return nil
}

// droppedTreesOf lists the trees of the drops in an undo log (entries
// with freesTrees, set only by DROP TABLE and DROP INDEX: the undo entry a
// rename records keeps a tree the catalog still holds).
func droppedTreesOf(log []undoEntry) []*btree.BTree {
	var trees []*btree.BTree
	for i := range log {
		e := &log[i]
		if !e.freesTrees {
			continue
		}
		switch e.action {
		case undoDropTable:
			if t := reclaimableTree(e.tableTree); t != nil {
				trees = append(trees, t)
			}
			for _, it := range e.tableIdxTrees {
				if t := reclaimableTree(it); t != nil {
					trees = append(trees, t)
				}
			}
			for _, pt := range e.partTrees {
				if t := reclaimableTree(pt); t != nil {
					trees = append(trees, t)
				}
			}
		case undoDropIndex:
			if t := reclaimableTree(e.indexTree); t != nil {
				trees = append(trees, t)
			}
		}
	}
	return trees
}

// reclaimDroppedTreesOf queues the trees a committing transaction's drops
// removed; called once the commit is applied.
func (c *Catalog) reclaimDroppedTreesOf(log []undoEntry) {
	c.treeReclaim.queue(droppedTreesOf(log))
}

// reclaimDroppedTrees queues trees a drop outside a transaction removed
// (no undo entry can bring them back).
func (c *Catalog) reclaimDroppedTrees(trees ...btree.TreeStore) {
	var list []*btree.BTree
	for _, t := range trees {
		if bt := reclaimableTree(t); bt != nil {
			list = append(list, bt)
		}
	}
	c.treeReclaim.queue(list)
}

// TableTreeNamesWithPrefix lists the catalog's table trees whose names
// start with prefix, such as a table's partition trees "t:" (tests).
func (c *Catalog) TableTreeNamesWithPrefix(prefix string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var names []string
	for name := range c.tableTrees {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}
	return names
}
