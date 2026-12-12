package catalog

import (
	"errors"
	"fmt"
	"sort"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// spilledApplyChunk is the number of keys commitSpilled writes per batch.
const spilledApplyChunk = 4096

// commitSpilled commits a transaction whose writes spilled
// (catalog_pending_spill.go). It is the batch commit
// (applyCommittedBatchWrites) without the batches: it takes every commit
// lock (the keys may fall in any shard), validates as that path does, logs
// through the manager (WriteSource streams the writes), then writes each
// tree's keys in key order and each index's net ops a chunk at a time, so
// COMMIT never holds the transaction's rows at once.
func (c *Catalog) commitSpilled(ts *catalogTxnState, mt *txn.Transaction, durable *func() error, vecSnap *vectorCommitSnapshot, uniqSnap *uniqueCommitSnapshot) error {
	sp := ts.spill
	if sp.failed != nil {
		return sp.failed
	}
	for i := range c.commitMu {
		c.commitMu[i].Lock()
	}
	defer func() {
		for i := len(c.commitMu) - 1; i >= 0; i-- {
			c.commitMu[i].Unlock()
		}
	}()
	if c.schemaChangedSince(ts) {
		return fmt.Errorf("%w: the schema of a table this transaction writes changed", txn.ErrConflict)
	}
	if c.fkChildrenAppeared(ts) {
		return fmt.Errorf("%w: a row now references a row this transaction deletes or changes", txn.ErrConflict)
	}
	if err := validateReadValues(ts); err != nil {
		return err
	}
	if err := validateWriteReads(ts); err != nil {
		return err
	}

	// Trees and indexes written, and the net index ops of the writes held
	// in memory (the later ones: they win over the spilled ops).
	tables := ts.writtenTreeNames()
	sort.Strings(tables)
	tableTrees := make(map[string]btree.TreeStore, len(tables))
	for _, name := range tables {
		tree := ts.treeCache[name]
		if tree == nil {
			return fmt.Errorf("partition tree %s not found", name)
		}
		tableTrees[name] = tree
	}
	memIdx := make(map[string]map[string]pendingIdxOp)
	for _, pw := range ts.pendingMem {
		for _, u := range pw.IndexUpdates {
			m := memIdx[u.IndexName]
			if m == nil {
				m = make(map[string]pendingIdxOp)
				memIdx[u.IndexName] = m
			}
			m[u.Key] = pendingIdxOp{isDelete: u.IsDelete, value: u.Value}
		}
	}
	indexNames := make([]string, 0, len(sp.indexes)+len(memIdx))
	seen := make(map[string]bool)
	for name, n := range sp.indexes {
		if n > 0 && !seen[name] {
			seen[name] = true
			indexNames = append(indexNames, name)
		}
	}
	for name := range memIdx {
		if !seen[name] {
			seen[name] = true
			indexNames = append(indexNames, name)
		}
	}
	sort.Strings(indexNames)
	indexTrees := make(map[string]btree.TreeStore, len(indexNames))
	for _, name := range indexNames {
		tree := ts.treeCache[indexCacheKey(name)]
		if tree == nil {
			return fmt.Errorf("index tree %s not found", name)
		}
		indexTrees[name] = tree
	}
	// eachIndexOp yields index name's net ops: the spilled ones not
	// overridden in memory, in key order, then the memory ones.
	eachIndexOp := func(name string, fn func(key string, op pendingIdxOp) error) error {
		mem := memIdx[name]
		var ferr error
		sp.eachSpilledIndexOp(name, nil, nil, func(k string, put bool, val []byte) bool {
			if _, over := mem[k]; over {
				return true
			}
			ferr = fn(k, pendingIdxOp{isDelete: !put, value: val})
			return ferr == nil
		})
		if ferr != nil {
			return ferr
		}
		if sp.failed != nil {
			return sp.failed
		}
		keys := make([]string, 0, len(mem))
		for k := range mem {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if err := fn(k, mem[k]); err != nil {
				return err
			}
		}
		return nil
	}
	if err := c.validateUniqueAtCommitPuts(ts, uniqSnap, func(name string, fn func(key, val []byte) error) error {
		return eachIndexOp(name, func(k string, op pendingIdxOp) error {
			if op.isDelete {
				return nil
			}
			return fn([]byte(k), op.value)
		})
	}, indexTrees); err != nil {
		return err
	}

	mt.SetWriteSource(ts)
	mt.SetReadSource(ts)
	wait, err := mt.CommitDeferred()
	if err != nil {
		return fmt.Errorf("txn manager commit: %w", err)
	}
	*durable = wait
	defer c.beginApplyPending(ts)()

	// Rows, tree by tree, each key's last write (spilled keys in key
	// order, then the ones in memory). Any error after mt.CommitDeferred is
	// wrapped in errPostWALApply so commitTransaction fail-stops the WAL.
	pending := ts.getPendingWriteMap()
	dead := make(map[string]int64) // tombstones written, as noteCommittedTombstones counts them
	for _, name := range tables {
		tree := tableTrees[name]
		keys := make([][]byte, 0, spilledApplyChunk)
		vals := make([][]byte, 0, spilledApplyChunk)
		flush := func() error {
			if len(keys) == 0 {
				return nil
			}
			if err := tree.PutBatch(keys, vals); err != nil {
				return errPostWALApply{fmt.Errorf("failed to apply buffered writes to %s: %w", name, err)}
			}
			keys, vals = keys[:0], vals[:0]
			return nil
		}
		for k, pw := range pending[name].all() {
			keys = append(keys, []byte(k))
			vals = append(vals, pw.Value)
			if bytesContainDeletedAt(pw.Value) {
				dead[name]++
			}
			if len(keys) == spilledApplyChunk {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if sp.failed != nil {
			return errPostWALApply{sp.failed}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	// Index ops, index by index.
	for _, name := range indexNames {
		tree := indexTrees[name]
		var puts, putVals, dels [][]byte
		flush := func() error {
			if len(puts) > 0 {
				if err := tree.PutBatch(puts, putVals); err != nil {
					return errPostWALApply{fmt.Errorf("failed to apply buffered index writes to %s: %w", name, err)}
				}
				puts, putVals = puts[:0], putVals[:0]
			}
			if len(dels) > 0 {
				if err := tree.DeleteBatch(dels); err != nil {
					return errPostWALApply{fmt.Errorf("failed to apply buffered index deletes to %s: %w", name, err)}
				}
				dels = dels[:0]
			}
			return nil
		}
		err := eachIndexOp(name, func(k string, op pendingIdxOp) error {
			if op.isDelete {
				dels = append(dels, []byte(k))
			} else {
				puts = append(puts, []byte(k))
				putVals = append(putVals, op.value)
			}
			if len(puts)+len(dels) >= spilledApplyChunk {
				return flush()
			}
			return nil
		})
		if err != nil {
			var postErr errPostWALApply
			if errors.As(err, &postErr) {
				return err
			}
			return errPostWALApply{err}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	if vecSnap != nil {
		if vecErr := c.applyCommitVectorUpdates(vecSnap, ts.pendingFrom(0)); vecErr != nil {
			return errPostWALApply{fmt.Errorf("failed to apply vector index updates: %w", vecErr)}
		}
	}
	c.noteCommittedTables(ts)
	c.addDeadTuples(dead)
	ts.clearPending()
	ts.writtenTrees.Store(nil)
	return nil
}
