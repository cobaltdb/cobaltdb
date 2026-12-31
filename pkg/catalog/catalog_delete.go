package catalog

import (
	"context"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"sort"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// deleteEntry tracks a row to be deleted
type deleteEntry struct {
	key   []byte
	value []byte
	// read (hasRead): the row's signature as the scan read it, for the
	// write to carry (readOnWrite).
	read     readSig
	hasRead  bool
	row      []interface{} // decoded row for RETURNING clause
	version  RowVersion    // decoded version for soft-delete re-encode (avoids double-decode)
	treeName string        // which partition tree this entry came from
	// vectorDeleted records that the row key was removed from the table's
	// vector indexes. The DIRECT path applies vector deletions immediately
	// (HNSW.Delete), unlike the soft-delete B-tree write, so its
	// statement-level rollback must restore them explicitly or live rows go
	// invisible to vector search. The BUFFERED path defers the node deletion
	// to COMMIT (refactor.md §1.16) and leaves this flag false, making the
	// statement-failure restores correct no-ops for its entries.
	vectorDeleted bool
}

// deleteSnapshot holds all Catalog metadata needed for the buffered DELETE scan.
// It is built under a brief Catalog.mu RLock and then used without the lock.
type deleteSnapshot struct {
	table       *TableDef
	trees       []btree.TreeStore
	treeNames   []string
	indexedRows []string
	useIndex    bool
}

func (c *Catalog) Delete(ctx context.Context, stmt *query.DeleteStmt, args []interface{}) (int64, int64, error) {
	return retryAfterDDL(func() (int64, int64, error) { return c.deleteOnce(ctx, stmt, args) })
}

func (c *Catalog) deleteOnce(ctx context.Context, stmt *query.DeleteStmt, args []interface{}) (int64, int64, error) {
	defer c.bindSubqueryCache()()
	nested := ctx != nil && ctx.Value(stmtLockKey{}) != nil
	if stmt.Truncate {
		c.mu.RLock()
		err := c.ensureTruncatableLocked(stmt.Table)
		c.mu.RUnlock()
		if err != nil {
			return 0, 0, err
		}
		// InnoDB re-creates a truncated table: snapshots taken before
		// cannot read it (1412, catalog_read_view.go).
		c.noteTableDefinition(stmt.Table)
	}
	// DELETE reads matching rows and then removes them under only c.mu.RLock(),
	// so concurrent autocommit deletes (and deletes racing an autocommit UPDATE)
	// can interleave between the read and the write. Serialize them on the same
	// lock Update uses; explicit transactions rely on commit-time validation.
	if c.getCurrentTxn() == nil {
		c.autocommitWriteMu.Lock()
		defer c.autocommitWriteMu.Unlock()
		// Not past rows other transactions lock
		// (catalog_direct_write_locks.go).
		leave, err := c.enterDirectWrite()
		if err != nil {
			return 0, 0, err
		}
		defer leave()
	}
	// The statement writes straight to the trees (autocommit) or buffers
	// writes built from table definitions that column DDL must not change
	// meanwhile; held shared, see forUpdateMu.
	ctx, release := c.holdStatementLock(ctx)
	defer release()

	// Fast path: resolve table metadata from schema cache without lock.
	table, ver, cacheHit := c.getCachedTable(stmt.Table)
	if !cacheHit {
		c.mu.RLock()
		var err error
		table, err = c.getTableLocked(stmt.Table)
		if err != nil && err != ErrTableNotFound {
			c.mu.RUnlock()
			return 0, 0, err
		}
		// Don't return ErrTableNotFound here — deleteLocked may need to check
		// for INSTEAD OF triggers on views.
		if table != nil {
			ver = c.schemaVersion.Load()
			c.putCachedTable(stmt.Table, table)
		}
		c.mu.RUnlock()
	}

	c.mu.RLock()
	if err := c.statementDDLWaitLocked(nested, stmt); err != nil {
		c.mu.RUnlock()
		return 0, 0, err
	}
	if table != nil && c.schemaVersion.Load() != ver {
		var err error
		table, err = c.getTableLocked(stmt.Table)
		if err != nil && err != ErrTableNotFound {
			c.mu.RUnlock()
			return 0, 0, err
		}
	}

	// Check for INSTEAD OF DELETE trigger first (for views)
	if trig := c.findInsteadOfTrigger(stmt.Table, "DELETE"); trig != nil {
		defer c.mu.RUnlock()
		return c.executeInsteadOfDeleteTrigger(ctx, trig, stmt, args)
	}

	if table == nil {
		var err error
		table, err = c.getTableLocked(stmt.Table)
		if err != nil {
			c.mu.RUnlock()
			return 0, 0, err
		}
	}
	if err := validateReturningColumns(table, stmt.Returning); err != nil {
		c.mu.RUnlock()
		return 0, 0, err
	}
	if table.Type == "foreign" {
		c.mu.RUnlock()
		return 0, 0, fmt.Errorf("cannot delete from foreign table '%s'", stmt.Table)
	}

	// Handle DELETE with USING/JOIN or target alias. The USING path models
	// the target table as a SELECT source, which lets qualified alias
	// references resolve in WHERE.
	if stmt.Alias != "" || len(stmt.Using) > 0 || len(stmt.Joins) > 0 {
		defer c.mu.RUnlock()
		return c.deleteWithUsingLocked(ctx, stmt, args)
	}

	useBuffer := c.isBufferedMode()
	ts := c.getCurrentTxn()

	if !useBuffer {
		defer c.mu.RUnlock()
		return c.deleteLocked(ctx, stmt, args, table)
	}
	// REPEATABLE READ and SERIALIZABLE: the rows and gaps the WHERE reads
	// (catalog_gap_locks.go).
	if gapLocking(ts) {
		if err := c.lockReadGaps(ts, table, stmt.Where, args, dmlTableNames(stmt.Table, stmt.Alias), true, false); err != nil {
			c.mu.RUnlock()
			return 0, 0, err
		}
	}

	// Buffered path: snapshot and release lock for scan.
	snap, err := c.buildDeleteSnapshot(table, stmt, args)
	if err != nil {
		c.mu.RUnlock()
		return 0, 0, err
	}
	var flush func([]deleteEntry) error
	scanStart := 0
	if ts != nil && c.deleteStreams(table, stmt) {
		scanStart = ts.pendingLen()
		flush = func(chunk []deleteEntry) error {
			c.mu.RLock()
			defer c.mu.RUnlock()
			return c.bufferDeleteEntries(ctx, table, stmt, chunk, ts)
		}
	}
	c.mu.RUnlock()

	entries, rowsAffected, err := c.scanDeleteEntries(ctx, stmt, args, snap, ts, flush)
	if err != nil {
		if flush != nil && ts.pendingLen() > scanStart {
			ts.truncatePending(scanStart)
		}
		return 0, rowsAffected, err
	}
	c.orderDeleteEntries(table, stmt.OrderBy, entries, args)

	c.mu.RLock()
	defer c.mu.RUnlock()

	pendingWriteStartPos := 0
	if ts != nil {
		pendingWriteStartPos = ts.pendingLen()
		if flush != nil {
			pendingWriteStartPos = scanStart // the chunks written already
		}
	}

	var returningRows [][]interface{}
	var returningCols []string
	if len(stmt.Returning) > 0 && rowsAffected > 0 {
		for _, entry := range entries {
			returningRow, cols, err := c.evaluateReturning(stmt.Returning, entry.row, table, args)
			if err != nil {
				if ts != nil {
					ts.truncatePending(pendingWriteStartPos)
				}
				return 0, rowsAffected, fmt.Errorf("RETURNING clause failed: %w", err)
			}
			returningRows = append(returningRows, returningRow)
			if returningCols == nil {
				returningCols = cols
			}
		}
	}

	if err := c.bufferDeleteEntries(ctx, table, stmt, entries, ts); err != nil {
		if ts != nil {
			ts.truncatePending(pendingWriteStartPos)
		}
		if vErr := c.restoreVectorIndexesForDelete(table, entries); vErr != nil {
			return 0, rowsAffected, fmt.Errorf("%w; vector index restore failed: %v", err, vErr)
		}
		return 0, rowsAffected, err
	}

	c.invalidateQueryCache(stmt.Table)

	c.storeDMLReturning(ctx, table, stmt.Returning, returningRows, returningCols)

	return 0, rowsAffected, nil
}

func (c *Catalog) buildDeleteSnapshot(table *TableDef, stmt *query.DeleteStmt, args []interface{}) (*deleteSnapshot, error) {
	snap := &deleteSnapshot{table: table}
	trees, treeNames, err := c.getPartitionTreesAndNames(table, "", stmt.Where, args)
	if err != nil {
		return nil, err
	}
	snap.trees = trees
	snap.treeNames = treeNames
	if stmt.Where != nil {
		indexedRows, useIndex, err := c.useIndexForQueryWithArgs(stmt.Table, stmt.Where, args)
		if err != nil {
			return nil, err
		}
		snap.indexedRows, snap.useIndex = indexedRows, useIndex
	}
	return snap, nil
}

// scanDeleteEntries returns the matched rows' entries. With flush, it
// hands them over every updateChunkRows rows (flush buffers them) and
// returns the rest; it then reads the transaction's pending writes as
// they were before its first chunk (deleteStreams).
func (c *Catalog) scanDeleteEntries(ctx context.Context, stmt *query.DeleteStmt, args []interface{}, snap *deleteSnapshot, ts *catalogTxnState, flush func([]deleteEntry) error) ([]deleteEntry, int64, error) {
	table := snap.table
	trees := snap.trees
	treeNames := snap.treeNames
	indexedRows := snap.indexedRows
	useIndex := snap.useIndex
	useBuffer := c.isBufferedMode()

	var entries []deleteEntry
	rowsAffected := int64(0)
	// chunk writes out the entries collected so far.
	chunk := func() error {
		if flush == nil || len(entries) < updateChunkRows {
			return nil
		}
		if err := flush(entries); err != nil {
			return err
		}
		deleteChunks.Add(1)
		entries = make([]deleteEntry, 0, updateChunkRows)
		return nil
	}

	for i, tree := range trees {
		treeName := treeNames[i]

		var pendingKeys *pendingTreeWrites
		if ts != nil {
			pendingKeys = ts.getPendingWriteMap()[treeName]
		}
		// The keys written before the statement, when its chunks will
		// write more: they are the pending keys the scan may still meet
		// after the table's keys.
		var pendingBefore []string
		if flush != nil && pendingKeys.size() > 0 {
			for k := range pendingKeys.keys() {
				pendingBefore = append(pendingBefore, k)
			}
		}

		if useIndex {
			for _, pkStr := range indexedRows {
				key := []byte(pkStr)
				valueData, err := tree.Get(key)
				found := err == nil && valueData != nil
				var rd readSig
				hasRd := false
				if pwValue, ok := pendingKeys.get(pkStr); ok {
					valueData = pwValue.Value
					found = true
				} else if useBuffer && !found {
					// A missing row is recorded too (as nil): if a concurrent
					// transaction inserts it, COMMIT fails with a conflict
					// rather than this transaction acting on a stale absence.
					c.recordManagerReadTs(ts, treeName, pkStr, valueData, tree)
				} else if useBuffer && c.storedRowMatches(table, valueData, stmt.Where, args) {
					// A row the WHERE rejects is not read.
					rd, hasRd = readOnWrite(ts, treeName, pkStr, valueData, tree)
				}
				if !found {
					continue
				}
				n := len(entries)
				if err := c.processDeleteRow(ctx, table, tree, treeName, key, valueData, stmt, args, &entries, &rowsAffected); err != nil {
					return entries, rowsAffected, err
				}
				if hasRd {
					if len(entries) > n {
						entries[len(entries)-1].read, entries[len(entries)-1].hasRead = rd, true
					} else {
						c.recordManagerReadTs(ts, treeName, pkStr, valueData, tree)
					}
				}
				if err := chunk(); err != nil {
					return entries, rowsAffected, err
				}
			}
			continue
		}

		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return entries, 0, fmt.Errorf("failed to scan table for DELETE: %w", err)
		}
		seenPending := make(map[string]bool)
		for iter.HasNext() {
			k, valueData, err := iter.NextString()
			if err != nil {
				iter.Close()
				return entries, rowsAffected, fmt.Errorf("failed to read table for DELETE: %w", err)
			}
			fromPending := false
			if pwValue, ok := pendingKeys.get(k); ok {
				valueData = pwValue.Value
				seenPending[k] = true
				fromPending = true
			}

			row, version, live, err := decodeLiveRowFull(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return entries, rowsAffected, fmt.Errorf("delete: failed to decode row in table %s: %w", table.Name, err)
			}
			if !live {
				continue
			}

			if stmt.Where != nil {
				matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
				if err != nil {
					iter.Close()
					return entries, rowsAffected, fmt.Errorf("WHERE evaluation error: %w", err)
				}
				if !matched {
					continue
				}
			}

			if allowed, rlsErr := c.checkRowAccessLocked(ctx, stmt.Table, table.Columns, row, security.PolicyDelete); rlsErr != nil || !allowed {
				continue
			}

			var rd readSig
			hasRd := false
			if !fromPending && useBuffer {
				rd, hasRd = readOnWrite(ts, treeName, k, valueData, tree)
			}

			keyCopy := make([]byte, len(k))
			copy(keyCopy, []byte(k))
			valueCopy := make([]byte, len(valueData))
			copy(valueCopy, valueData)
			if !fromPending {
				// Decoded strings view the bytes they came from: the entry's
				// row is read again from its own copy, so the scan's value
				// blocks (and the other rows in them) are not kept alive.
				row = ownedRow(row, valueCopy, len(table.Columns))
			}

			entries = append(entries, deleteEntry{key: keyCopy, value: valueCopy, row: row, version: version, treeName: treeName, read: rd, hasRead: hasRd})
			rowsAffected++
			if err := chunk(); err != nil {
				iter.Close()
				return entries, rowsAffected, err
			}
		}
		iter.Close()

		var pendingKeyList []string
		if flush != nil {
			for _, k := range pendingBefore {
				if !seenPending[k] {
					pendingKeyList = append(pendingKeyList, k)
				}
			}
		} else {
			for k := range pendingKeys.keys() {
				if !seenPending[k] {
					pendingKeyList = append(pendingKeyList, k)
				}
			}
		}
		sort.Strings(pendingKeyList)
		if pendingKeys != nil {
			for _, k := range pendingKeyList {
				key := []byte(k)
				valueData := pendingKeys.at(k).Value
				row, version, live, err := decodeLiveRowFull(valueData, len(table.Columns))
				if err != nil {
					return entries, rowsAffected, fmt.Errorf("delete: failed to decode pending row in table %s: %w", table.Name, err)
				}
				if !live {
					continue
				}
				if stmt.Where != nil {
					matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
					if err != nil {
						return entries, rowsAffected, fmt.Errorf("WHERE evaluation error: %w", err)
					}
					if !matched {
						continue
					}
				}
				if allowed, rlsErr := c.checkRowAccessLocked(ctx, stmt.Table, table.Columns, row, security.PolicyDelete); rlsErr != nil || !allowed {
					continue
				}
				keyCopy := make([]byte, len(key))
				copy(keyCopy, key)
				valueCopy := make([]byte, len(valueData))
				copy(valueCopy, valueData)
				entries = append(entries, deleteEntry{key: keyCopy, value: valueCopy, row: row, version: version, treeName: treeName})
				rowsAffected++
				if err := chunk(); err != nil {
					return entries, rowsAffected, err
				}
			}
		}
	}

	return entries, rowsAffected, nil
}

func (c *Catalog) deleteLocked(ctx context.Context, stmt *query.DeleteStmt, args []interface{}, tableArg ...*TableDef) (int64, int64, error) {
	// Check for INSTEAD OF DELETE trigger first (for views)
	if trig := c.findInsteadOfTrigger(stmt.Table, "DELETE"); trig != nil {
		return c.executeInsteadOfDeleteTrigger(ctx, trig, stmt, args)
	}

	var table *TableDef
	if len(tableArg) > 0 && tableArg[0] != nil {
		table = tableArg[0]
	} else {
		var err error
		table, err = c.getTableLocked(stmt.Table)
		if err != nil {
			return 0, 0, err
		}
	}
	if table.Type == "foreign" {
		return 0, 0, fmt.Errorf("cannot delete from foreign table '%s'", stmt.Table)
	}
	defer bindErrorTable(table)()

	// Handle DELETE with USING/JOIN or target alias. The USING path models
	// the target table as a SELECT source, which lets qualified alias
	// references resolve in WHERE.
	if stmt.Alias != "" || len(stmt.Using) > 0 || len(stmt.Joins) > 0 {
		return c.deleteWithUsingLocked(ctx, stmt, args)
	}

	// Determine if we can use buffered writes for this delete.
	useBuffer := c.isBufferedMode()

	// Cache transaction state to avoid repeated goroutine-shard lookups.
	ts := c.getCurrentTxn()
	txnActive := ts != nil && ts.txnActive

	// Get trees for scanning (pruning provably irrelevant partitions when partitioned)
	trees, treeNames, err := c.getPartitionTreesAndNames(table, "", stmt.Where, args)
	if err != nil {
		return 0, 0, err
	}
	// REPEATABLE READ and SERIALIZABLE: the rows and gaps the WHERE reads
	// (catalog_gap_locks.go).
	if gapLocking(ts) {
		if err := c.lockReadGaps(ts, table, stmt.Where, args, dmlTableNames(stmt.Table, stmt.Alias), true, false); err != nil {
			return 0, 0, err
		}
	}

	snap := &deleteSnapshot{
		table:     table,
		trees:     trees,
		treeNames: treeNames,
	}
	if stmt.Where != nil {
		indexedRows, useIndex, err := c.useIndexForQueryWithArgs(stmt.Table, stmt.Where, args)
		if err != nil {
			return 0, 0, err
		}
		snap.indexedRows, snap.useIndex = indexedRows, useIndex
	}
	entries, rowsAffected, err := c.scanDeleteEntries(ctx, stmt, args, snap, ts, nil)
	if err != nil {
		return 0, rowsAffected, err
	}
	c.orderDeleteEntries(table, stmt.OrderBy, entries, args)

	// Track pending-write start position for statement-level rollback in buffered mode.
	pendingWriteStartPos := 0
	if ts != nil {
		pendingWriteStartPos = ts.pendingLen()
	}

	var returningRows [][]interface{}
	var returningCols []string
	if len(stmt.Returning) > 0 && rowsAffected > 0 {
		for _, entry := range entries {
			returningRow, cols, err := c.evaluateReturning(stmt.Returning, entry.row, table, args)
			if err != nil {
				if ts != nil {
					ts.truncatePending(pendingWriteStartPos)
				}
				return 0, rowsAffected, fmt.Errorf("RETURNING clause failed: %w", err)
			}
			returningRows = append(returningRows, returningRow)
			if returningCols == nil {
				returningCols = cols
			}
		}
	}

	// Apply soft deletes (FK enforcement, index cleanup, WAL, triggers)
	if useBuffer {
		if err := c.bufferDeleteEntries(ctx, table, stmt, entries, ts); err != nil {
			if ts != nil {
				ts.truncatePending(pendingWriteStartPos)
			}
			if vErr := c.restoreVectorIndexesForDelete(table, entries); vErr != nil {
				return 0, rowsAffected, fmt.Errorf("%w; vector index restore failed: %v", err, vErr)
			}
			return 0, rowsAffected, err
		}
	} else {
		if _, applyErr := c.applyDeleteEntries(ctx, table, stmt, entries, ts, txnActive); applyErr != nil {
			if rbErr := c.rollbackAppliedDeleteEntries(stmt.Table, entries); rbErr != nil {
				return 0, rowsAffected, fmt.Errorf("%w; rollback failed: %v", applyErr, rbErr)
			}
			return 0, rowsAffected, applyErr
		}
	}

	// Invalidate query cache for the affected table
	c.invalidateQueryCache(stmt.Table)

	// Store returning rows for retrieval
	c.storeDMLReturning(ctx, table, stmt.Returning, returningRows, returningCols)

	return 0, rowsAffected, nil
}

func (c *Catalog) DeleteRow(ctx context.Context, tableName string, pkValue interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.deleteRowLocked(ctx, tableName, pkValue)
}

// processDeleteRow processes a single row deletion from index lookup
func (c *Catalog) processDeleteRow(ctx context.Context, table *TableDef, tree btree.TreeStore, treeName string, key []byte, valueData []byte,
	stmt *query.DeleteStmt, args []interface{}, entries *[]deleteEntry, rowsAffected *int64) error {

	// Decode row with version info
	row, version, live, err := decodeLiveRowFull(valueData, len(table.Columns))
	if err != nil {
		return fmt.Errorf("delete: failed to decode row in table %s: %w", table.Name, err)
	}

	// Skip already deleted rows
	if !live {
		return nil
	}

	// Apply WHERE clause to filter (in case of partial index match)
	if stmt.Where != nil {
		matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
		if err != nil {
			return fmt.Errorf("WHERE evaluation error: %w", err)
		}
		if !matched {
			return nil
		}
	}

	// Apply Row-Level Security check for DELETE
	if allowed, rlsErr := c.checkRowAccessLocked(ctx, stmt.Table, table.Columns, row, security.PolicyDelete); rlsErr != nil || !allowed {
		return nil
	}

	// Make copies of key and value
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)
	valueCopy := make([]byte, len(valueData))
	copy(valueCopy, valueData)

	*entries = append(*entries, deleteEntry{key: keyCopy, value: valueCopy, row: row, version: version, treeName: treeName})
	*rowsAffected++
	return nil
}

// deleteRowLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) deleteRowLocked(ctx context.Context, tableName string, pkValue interface{}) error {
	tree, exists := c.tableTrees[tableName]
	if !exists {
		return fmt.Errorf("table %s has no data", tableName)
	}

	// Cache transaction state to avoid repeated goroutine-shard lookups.
	ts := c.getCurrentTxn()
	txnActive := ts != nil && ts.txnActive

	// Serialize the primary key using the same format as Insert
	key := c.serializePK(pkValue, tree)

	// Get old value for undo log and index cleanup
	oldData, err := tree.Get(key)
	if err != nil {
		return nil // Key doesn't exist, nothing to delete
	}

	table := c.tables[tableName]

	var oldRow []interface{}
	var oldVersion RowVersion
	if table != nil {
		vrow, decErr := decodeVersionedRow(oldData, len(table.Columns))
		if decErr == nil {
			oldRow = vrow.Data
			oldVersion = vrow.Version
		}
	}

	// Cascade FK enforcement before deleting indexes or the row.
	if table != nil && oldRow != nil {
		fke := NewForeignKeyEnforcer(c)
		if fkErr := fke.OnDeleteRow(ctx, tableName, oldRow); fkErr != nil {
			return fmt.Errorf("cascade delete: %w", fkErr)
		}
		// The cascade reached this row (a self-referencing or cyclic key)
		// and deleted it already.
		if len(fke.appliedDeletes) > 0 && c.rowDeletedLocked(table, tableName, key) {
			return nil
		}
	}

	// Clean up index entries
	var idxChanges []indexUndoEntry
	var deletedIndexEntries []deletedIndexEntry
	if table != nil && oldRow != nil {
		for idxName, idxTree := range c.indexTrees {
			idxDef := c.indexes[idxName]
			if idxDef != nil && idxDef.TableName == tableName && len(idxDef.Columns) > 0 {
				deletedEntry, err := deleteIndexEntryForRowTracked(idxName, table, idxDef, idxTree, oldRow, key)
				if err != nil {
					if rbErr := c.rebuildTableIndexesLocked(tableName); rbErr != nil {
						return fmt.Errorf("failed to delete from index %s: %w; index rebuild failed: %v", idxName, err, rbErr)
					}
					return fmt.Errorf("failed to delete from index %s: %w", idxName, err)
				}
				if deletedEntry != nil {
					deletedIndexEntries = append(deletedIndexEntries, *deletedEntry)
					if txnActive {
						idxChanges = append(idxChanges, indexUndoEntry{
							indexName: idxName,
							key:       append([]byte(nil), deletedEntry.key...),
							oldValue:  append([]byte(nil), deletedEntry.value...),
							wasAdded:  false,
						})
					}
				}
			}
		}
	}

	// Soft delete: mark row as deleted instead of physically deleting
	oldVersion.markDeleted(time.Now())

	// Re-encode and store the soft-deleted row (binary-safe).
	deletedValueData, err := encodeVersionedRowFull(oldRow, oldVersion)
	if err != nil {
		if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
			return fmt.Errorf("failed to encode deleted row: %w; failed to restore deleted index entries: %v", err, restoreErr)
		}
		return fmt.Errorf("failed to encode deleted row: %w", err)
	}

	if err := tree.Put(key, deletedValueData); err != nil {
		if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
			return fmt.Errorf("failed to soft delete row: %w; failed to restore deleted index entries: %v", err, restoreErr)
		}
		return err
	}

	// Record undo log entry for rollback only after the delete is durable in the tree.
	if txnActive {
		keyCopy := make([]byte, len(key))
		copy(keyCopy, key)
		oldCopy := make([]byte, len(oldData))
		copy(oldCopy, oldData)
		c.appendUndoEntry(undoEntry{
			action:       undoDelete,
			tableName:    tableName,
			key:          keyCopy,
			oldValue:     oldCopy,
			indexChanges: idxChanges,
		})
	}

	return nil
}

// applyDeleteEntries performs soft deletion of collected entries: FK enforcement,
// index cleanup, WAL logging, undo tracking, and AFTER DELETE triggers.
// Returns the number of rows processed and any error encountered.
func (c *Catalog) applyDeleteEntries(ctx context.Context, table *TableDef, stmt *query.DeleteStmt, entries []deleteEntry, ts *catalogTxnState, txnActive bool) (int64, error) {
	if err := StrictConversionError(); err != nil {
		return 0, err // its WHERE met a conversion strict mode refuses
	}
	// Foreign key enforcer for CASCADE/RESTRICT actions
	fke := NewForeignKeyEnforcer(c)
	undoStart := 0
	if txnActive {
		undoStart = len(c.getCurrentTxnUndoLog())
	}
	rollbackFKActions := func(cause error) error {
		if rbErr := fke.rollbackAppliedDeletes(); rbErr != nil {
			return fmt.Errorf("%w; rollback failed: %v", cause, rbErr)
		}
		if rbErr := fke.rollbackAppliedUpdates(); rbErr != nil {
			return fmt.Errorf("%w; rollback failed: %v", cause, rbErr)
		}
		if txnActive {
			c.truncateUndoLog(undoStart)
		}
		return cause
	}

	var rowsAffected int64
	untrackReferenceRows := fke.trackDeletingReferenceRows(stmt.Table, entries)
	defer untrackReferenceRows()

	// Soft delete collected entries (mark as deleted for temporal versioning)
	for i := range entries {
		entry := &entries[i]

		// Fire the parent's BEFORE DELETE trigger BEFORE the FK cascade, so it
		// observes pre-statement state (e.g. children still present), per BEFORE
		// semantics. Running it after OnDeleteRow let it see already-cascaded
		// children.
		if trigErr := c.executeTriggers(ctx, stmt.Table, "DELETE", "BEFORE", nil, entry.row, table.Columns); trigErr != nil {
			return rowsAffected, rollbackFKActions(fmt.Errorf("BEFORE DELETE trigger failed: %w", trigErr))
		}

		// Run FK ON DELETE before any side effect. The
		// per-row mutation helper takes it from here.
		cascaded := len(fke.appliedDeletes)
		if fkErr := fke.OnDeleteRow(ctx, stmt.Table, entry.row); fkErr != nil {
			return rowsAffected, rollbackFKActions(fmt.Errorf("foreign key constraint: %w", fkErr))
		}
		// A self-referencing or cyclic ON DELETE CASCADE can reach this
		// row and delete it first; removing its index entries again failed
		// with "key not found" once the key had an index.
		if len(fke.appliedDeletes) > cascaded && c.rowDeletedLocked(table, entry.treeName, entry.key) {
			rowsAffected++
			continue
		}

		if err := c.applyDeleteEntryDirect(ctx, table, stmt, entry, ts, txnActive); err != nil {
			return rowsAffected, rollbackFKActions(err)
		}
		rowsAffected++
	}
	return rowsAffected, nil
}

// applyDeleteEntryDirect is the per-row extraction of the legacy direct
// delete path. The caller has already validated the entries slice
// and constructed the FK enforcer (see applyDeleteEntries for the
// surrounding setup). This helper owns: secondary index removal
// with UNIQUE/non-unique handling, vector-index removal, WAL
// append, undo-log entry recording (using the original value, not
// the soft-deleted one), BEFORE/AFTER DELETE triggers, the
// soft-delete B-tree update, and the dead-tuple counter bump for
// AutoVacuum.
//
// The trickiest concern is the soft-delete-after-FK order: the
// caller has already run fke.OnDeleteRow for this row, and the
// original (pre-soft-delete) value must be preserved in the undo
// log so rollback can restore the row verbatim. The helper reads
// entry.value once at the top, mutates indexes/vector/WAL/undo/
// triggers, and only at the very end re-encodes the soft-deleted
// version into the B-tree. Any error from any sub-step propagates
// so the caller's rollbackFKActions closure can roll back the FK
// tracker.
//
// Returns:
//   - err: any unrecoverable error. Caller breaks the loop and
//     rolls back the statement.
func (c *Catalog) applyDeleteEntryDirect(
	ctx context.Context,
	table *TableDef,
	stmt *query.DeleteStmt,
	entry *deleteEntry,
	ts *catalogTxnState,
	txnActive bool,
) error {
	key := entry.key
	row := entry.row
	version := entry.version

	// Remove from indexes first (before soft deleting the row), track for undo.
	var idxChanges []indexUndoEntry
	for idxName, idxTree := range c.indexTrees {
		idxDef := c.indexes[idxName]
		if idxDef.TableName != stmt.Table || len(idxDef.Columns) == 0 {
			continue
		}
		indexKey, ok := buildCompositeIndexKey(table, idxDef, row)
		if !ok {
			continue
		}
		if idxDef.Unique {
			oldIdxVal, getErr := idxTree.Get([]byte(indexKey))
			if delErr := idxTree.Delete([]byte(indexKey)); delErr != nil {
				return fmt.Errorf("failed to delete from unique index %s: %w", idxName, delErr)
			}
			if txnActive && getErr == nil {
				idxChanges = append(idxChanges, indexUndoEntry{
					indexName: idxName,
					key:       []byte(indexKey),
					oldValue:  oldIdxVal,
					wasAdded:  false, // was deleted
				})
			}
		} else {
			// For non-unique indexes, delete the compound key "indexValue\x00pk".
			compoundKey := indexKey + "\x00" + string(key)
			oldIdxVal, getErr := idxTree.Get([]byte(compoundKey))
			if delErr := idxTree.Delete([]byte(compoundKey)); delErr != nil {
				return fmt.Errorf("failed to delete from index %s: %w", idxName, delErr)
			}
			if txnActive && getErr == nil {
				idxChanges = append(idxChanges, indexUndoEntry{
					indexName: idxName,
					key:       []byte(compoundKey),
					oldValue:  oldIdxVal,
					wasAdded:  false, // was deleted
				})
			}
		}
	}

	// Update vector indexes - delete the row from vector indexes.
	if err := c.updateVectorIndexesForDelete(stmt.Table, string(key)); err != nil {
		return err
	}
	entry.vectorDeleted = c.hasVectorIndexesForTable(stmt.Table)

	// Log to WAL before applying change.
	if c.wal != nil && txnActive {
		walData, err := encodeLogicalWALData(entry.treeName, key, nil) // the partition tree for a partitioned table
		if err != nil {
			return err
		}
		record := &storage.WALRecord{
			TxnID: ts.txnID,
			Type:  storage.WALDelete,
			Data:  walData,
		}
		if err := c.appendDirectWAL(ts, record); err != nil {
			return err
		}
	}

	// Record undo log entry for rollback. We use entry.value (the
	// original encoded row) so rollback can restore the row
	// verbatim — the soft-deleted re-encoded value below is for the
	// live B-tree only.
	if txnActive {
		keyCopy2 := make([]byte, len(key))
		copy(keyCopy2, key)
		valueCopy2 := make([]byte, len(entry.value))
		copy(valueCopy2, entry.value)
		// The row's own tree: a partition tree for a partitioned table
		// (the undo restored it into the table's unused main tree, so a
		// rolled-back DELETE lost the row).
		c.appendUndoEntry(undoEntry{
			action:       undoDelete,
			tableName:    stmt.Table,
			tableTree:    c.tableTrees[entry.treeName],
			key:          keyCopy2,
			oldValue:     valueCopy2,
			indexChanges: idxChanges,
		})
	}

	// (BEFORE DELETE trigger already fired by the caller, ahead of the FK cascade.)

	// Soft delete: mark row as deleted instead of physically deleting.
	deleteTree, exists := c.tableTrees[entry.treeName]
	if !exists {
		return fmt.Errorf("partition tree %s not found", entry.treeName)
	}

	// Mark as deleted with current timestamp.
	version.markDeleted(time.Now())

	// Re-encode and store the soft-deleted row (binary-safe).
	deletedValueData, err := encodeVersionedRowFull(row, version)
	if err != nil {
		return fmt.Errorf("failed to encode deleted row: %w", err)
	}

	if err := deleteTree.Put(key, deletedValueData); err != nil {
		return fmt.Errorf("failed to soft delete row: %w", err)
	}

	// Execute AFTER DELETE trigger per-row.
	if trigErr := c.executeTriggers(ctx, stmt.Table, "DELETE", "AFTER", nil, row, table.Columns); trigErr != nil {
		return fmt.Errorf("AFTER DELETE trigger failed: %w", trigErr)
	}

	// Track dead tuple for AutoVacuum.
	c.ensureVacuumMaps()
	c.vacuumMu.Lock()
	c.deadTuples[entry.treeName]++
	c.vacuumMu.Unlock()

	return nil
}

// hasVectorIndexesForTable reports whether any HNSW-backed vector index is
// registered for the table, i.e. whether updateVectorIndexesForDelete actually
// removes entries for it.
func (c *Catalog) hasVectorIndexesForTable(tableName string) bool {
	for _, vi := range c.vectorIndexes {
		if vi.TableName == tableName && vi.HNSW != nil {
			return true
		}
	}
	return false
}

// restoreVectorIndexesForDelete re-adds vector index entries for rows whose
// vector deletion succeeded before the statement failed and was rolled back.
// Without this, a rolled-back DELETE leaves live rows missing from vector
// indexes and vector searches silently return incomplete results.
func (c *Catalog) restoreVectorIndexesForDelete(table *TableDef, entries []deleteEntry) error {
	if table == nil {
		return nil
	}
	var firstErr error
	for i := range entries {
		entry := &entries[i]
		if !entry.vectorDeleted {
			continue
		}
		for _, vi := range c.vectorIndexes {
			if vi.TableName != table.Name || vi.HNSW == nil {
				continue
			}
			colIdx := table.GetColumnIndex(vi.ColumnName)
			if colIdx == -1 {
				continue
			}
			if err := c.indexRowForVector(vi, entry.row, string(entry.key), colIdx); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("failed to restore vector index %s for row %s: %w", vi.Name, entry.key, err)
			}
			if err := c.storeVectorIndexDef(vi); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("failed to persist vector index %s after restore: %w", vi.Name, err)
			}
		}
	}
	return firstErr
}

func (c *Catalog) rollbackAppliedDeleteEntries(tableName string, entries []deleteEntry) error {
	// Restore vector index entries first: the rows are about to go back live
	// and their vector deletions are not covered by rebuildTableIndexesLocked.
	table := c.tables[tableName]
	vectorErr := c.restoreVectorIndexesForDelete(table, entries)
	// A row that cannot be restored is reported, but the other rows are
	// still restored and the indexes still rebuilt from the rows: stopping
	// at the first failure left the index entries of rows that were never
	// deleted (their soft-delete write had failed) missing.
	var restoreErr error
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		deleteTree, exists := c.tableTrees[entry.treeName]
		if !exists {
			restoreErr = errors.Join(restoreErr, fmt.Errorf("partition tree %s not found", entry.treeName))
			continue
		}
		if err := deleteTree.Put(entry.key, entry.value); err != nil {
			restoreErr = errors.Join(restoreErr, fmt.Errorf("restore deleted row: %w", err))
		}
	}
	if err := c.rebuildTableIndexesLocked(tableName); err != nil {
		return errors.Join(restoreErr, err)
	}
	return errors.Join(restoreErr, vectorErr)
}

// bufferDeleteEntries buffers soft-deleted rows and their index mutations for
// commit-time application in MVCC buffered mode.
func (c *Catalog) bufferDeleteEntries(ctx context.Context, table *TableDef, stmt *query.DeleteStmt, entries []deleteEntry, ts *catalogTxnState) error {
	if err := StrictConversionError(); err != nil {
		return err // its WHERE met a conversion strict mode refuses
	}
	fke := NewForeignKeyEnforcer(c)
	untrackReferenceRows := fke.trackDeletingReferenceRows(stmt.Table, entries)
	defer untrackReferenceRows()
	for i := range entries {
		entry := &entries[i]

		// Fire the parent's BEFORE DELETE trigger BEFORE the FK cascade (BEFORE
		// semantics: it must observe pre-statement state, including children not
		// yet cascaded).
		if trigErr := c.executeTriggers(ctx, stmt.Table, "DELETE", "BEFORE", nil, entry.row, table.Columns); trigErr != nil {
			return fmt.Errorf("BEFORE DELETE trigger failed: %w", trigErr)
		}

		// Enforce foreign key ON DELETE before any side effect. The
		// per-row buffered-write helper takes it from here.
		if fkErr := fke.OnDeleteRow(ctx, stmt.Table, entry.row); fkErr != nil {
			return fmt.Errorf("foreign key constraint: %w", fkErr)
		}

		if err := c.applyDeleteEntryBuffered(ctx, table, stmt, entry, ts); err != nil {
			// The caller truncates ts.pendingWrites for this statement, so
			// cascade-deleted child rows go back live — restore their vector
			// entries too (pendingDeleteRow removes them immediately).
			if vErr := fke.restoreCascadeVectorDeletes(); vErr != nil {
				return fmt.Errorf("%w; cascade vector index restore failed: %v", err, vErr)
			}
			return err
		}
	}
	return nil
}

// applyDeleteEntryBuffered is the per-row extraction of the
// buffered (MVCC) delete path. The caller has already constructed
// the FK enforcer, started the untrackReferenceRows tracker, and
// run the FK ON DELETE check. The helper runs BEFORE/AFTER DELETE
// triggers, updates vector indexes, soft-encodes the row, builds
// the per-row index updates, and appends the row to
// ts.pendingWrites (plus the manager txn's WriteSet for conflict
// detection).
//
// Unlike the direct path, this helper does NOT touch the B-tree
// or append a WAL entry: the buffered write is deferred to
// commit time so the B-tree mutation and WAL append happen as a
// single batched operation. The per-row side effect is just the
// in-memory pendingWrites list plus the manager txn's WriteSet.
//
// Returns:
//   - err: any unrecoverable error. Caller breaks the loop and
//     rolls back the pending writes.
func (c *Catalog) applyDeleteEntryBuffered(
	ctx context.Context,
	table *TableDef,
	stmt *query.DeleteStmt,
	entry *deleteEntry,
	ts *catalogTxnState,
) error {
	key := entry.key
	row := entry.row
	version := entry.version

	// (BEFORE DELETE trigger already fired by the caller, ahead of the FK cascade.)

	// Vector node deletion is DEFERRED to COMMIT (refactor.md §1.16): the
	// Phase-2 tombstone sync removes the HNSW node via applyCommitVector
	// Updates, and in-transaction search visibility is the option-B overlay's
	// job. Deleting eagerly here leaked the uncommitted delete into every
	// concurrent search AND left rolled-back deletes permanently absent from
	// the index (ROLLBACK discards the tombstone but had no HNSW re-insert).
	// entry.vectorDeleted stays false: the statement-failure restore paths
	// (restoreVectorIndexesForDelete) become correct no-ops for this path.

	// Soft-delete encoding: mark deleted → re-encode.
	version.markDeleted(time.Now())
	deletedValueData, err := encodeVersionedRowFull(row, version)
	if err != nil {
		return fmt.Errorf("failed to encode deleted row: %w", err)
	}

	// Build the per-row index updates. These are applied at commit
	// time alongside the B-tree mutation.
	var idxUpdates []PendingIndexUpdate
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName != stmt.Table || len(idxDef.Columns) == 0 {
			continue
		}
		indexKey, ok := buildCompositeIndexKey(table, idxDef, row)
		if !ok || indexKey == "" {
			continue
		}
		var idxStorageKey []byte
		if idxDef.Unique {
			idxStorageKey = []byte(indexKey)
		} else {
			idxStorageKey = []byte(indexKey + "\x00" + string(key))
		}
		idxUpdates = append(idxUpdates, PendingIndexUpdate{
			IndexName: idxName,
			Key:       string(idxStorageKey),
			IsDelete:  true,
			Unique:    idxDef.Unique,
		})
	}

	// Buffer the write for commit-time application.
	if err := c.appendPendingWriteTs(ts, PendingWrite{
		TreeName:     entry.treeName,
		Key:          string(key),
		Value:        deletedValueData,
		IndexUpdates: idxUpdates,
		read:         entry.read,
		hasRead:      entry.hasRead,
	}); err != nil {
		return err
	}

	// Execute AFTER DELETE trigger per-row.
	if trigErr := c.executeTriggers(ctx, stmt.Table, "DELETE", "AFTER", nil, row, table.Columns); trigErr != nil {
		return fmt.Errorf("AFTER DELETE trigger failed: %w", trigErr)
	}

	return nil
}

// rowDeletedLocked reports whether the row under key is gone from its tree
// or soft-deleted (a cascade deleted it during the statement).
func (c *Catalog) rowDeletedLocked(table *TableDef, treeName string, key []byte) bool {
	if treeName == "" {
		treeName = table.Name
	}
	tree, ok := c.tableTrees[treeName]
	if !ok {
		return false
	}
	data, err := tree.Get(key)
	if err != nil || data == nil {
		return true
	}
	_, live, err := decodeLiveRow(data, len(table.Columns))
	return err == nil && !live
}

// ownedRow is row decoded again from data (bytes the caller owns), so its
// strings view data rather than the buffer row was decoded from; row
// itself if that fails.
func ownedRow(row []interface{}, data []byte, numCols int) []interface{} {
	own, _, live, err := decodeLiveRowFull(data, numCols)
	if err != nil || !live || len(own) != len(row) {
		return row
	}
	return own
}
