package catalog

import (
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// discardTemporaryTreesLocked frees the pages of a dropped temporary
// table's trees (its rows and indexes), called by DropTable under c.mu.
// Pages of dropped trees are otherwise reclaimed only at the next open,
// since the DROP may be rolled back and another session may still be
// reading the tree; neither holds for a temporary table, which only its
// session reads and which a ROLLBACK does not bring back. A session
// creating a temporary table per request grew the file and the buffer
// pool by about 16 KiB per table until a restart, and every statement
// got slower as the file grew.
//
// The trees are kept when the session's transaction may still write to
// them: it buffered writes (applied at COMMIT to the tree it cached) or
// logged undo entries (a ROLLBACK replays them into the tree). Those, and
// partitioned temporary tables, are reclaimed at the next open as before.
func (c *Catalog) discardTemporaryTreesLocked(table *TableDef, tree btree.TreeStore, indexTrees map[string]btree.TreeStore) {
	if table.Partition != nil {
		return
	}
	// c.mu is held: read the undo log directly (getCurrentTxnUndoLog
	// takes c.mu shared, which deadlocked on databases without a WAL).
	if ts := c.getCurrentTxn(); ts != nil {
		if ts.pendingLen() > 0 || len(ts.undoLog) > 0 {
			return
		}
	} else if len(c.undoLog) > 0 {
		return
	}
	discard := func(t btree.TreeStore) {
		if bt, ok := t.(*btree.BTree); ok {
			_ = btree.DiscardTree(bt) // a failure leaves the pages to the next open
			temporaryTreesDiscarded.Add(1)
		}
	}
	discard(tree)
	for _, t := range indexTrees {
		discard(t)
	}
}

// temporaryTreesDiscarded counts the trees discardTemporaryTreesLocked
// freed (tests).
var temporaryTreesDiscarded atomic.Int64

// TemporaryTreesDiscarded returns how many dropped temporary tables'
// trees had their pages freed at DROP.
func TemporaryTreesDiscarded() int64 { return temporaryTreesDiscarded.Load() }
