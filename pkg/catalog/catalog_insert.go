package catalog

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// indexSnapshot holds a single index definition and its tree reference
// captured under Catalog.mu so the buffered INSERT row loop can run lock-free.
type indexSnapshot struct {
	name string
	def  *IndexDef
	tree btree.TreeStore
}

// fkSnapshot holds a referenced table definition and tree for FK validation
// captured under Catalog.mu so the buffered INSERT row loop can run lock-free.
type fkSnapshot struct {
	table *TableDef
	tree  btree.TreeStore
}

type tableTreeSnapshot struct {
	name string
	tree btree.TreeStore
}

// insertSnapshot holds all Catalog metadata needed for the buffered INSERT path.
// It is built under a brief Catalog.mu RLock and then used without the lock.
type insertSnapshot struct {
	table    *TableDef
	tree     btree.TreeStore
	treeName string // tree name: the partition tree for partitioned tables, the table name otherwise
	indexes  []indexSnapshot
	triggers []*query.CreateTriggerStmt
	fkRefs   map[string]fkSnapshot
	pkTrees  []tableTreeSnapshot
}

// buildInsertSnapshot captures table tree, indexes, triggers, and FK references
// under Catalog.mu so the buffered path can release the lock before the row loop.
func (c *Catalog) buildInsertSnapshot(table *TableDef, stmt *query.InsertStmt, args []interface{}) (*insertSnapshot, error) {
	snap := &insertSnapshot{table: table}

	// Table tree (handles partitioned tables too).
	tree, treeName, err := c.getInsertTargetTree(table, stmt, args)
	if err != nil {
		return nil, err
	}
	snap.tree = tree
	snap.treeName = treeName
	if table.Partition != nil {
		for _, name := range table.getPartitionTreeNames() {
			if partitionTree, exists := c.tableTrees[name]; exists {
				snap.pkTrees = append(snap.pkTrees, tableTreeSnapshot{name: name, tree: partitionTree})
			}
		}
	}

	// Indexes for this table.
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName == table.Name {
			snap.indexes = append(snap.indexes, indexSnapshot{
				name: idxName,
				def:  idxDef,
				tree: c.indexTrees[idxName],
			})
		}
	}
	sortIndexSnapshots(table, snap.indexes)

	// Triggers.
	snap.triggers = c.getTriggersForTableLocked(table.Name, "INSERT")

	// FK referenced tables.
	if len(table.ForeignKeys) > 0 {
		snap.fkRefs = make(map[string]fkSnapshot, len(table.ForeignKeys))
		for _, fk := range c.enforcedForeignKeys(table) {
			if _, ok := snap.fkRefs[fk.ReferencedTable]; ok {
				continue
			}
			refTable, err := c.getTableLocked(fk.ReferencedTable)
			if err != nil {
				continue
			}
			refTree, exists := c.tableTrees[fk.ReferencedTable]
			if !exists {
				continue
			}
			snap.fkRefs[fk.ReferencedTable] = fkSnapshot{table: refTable, tree: refTree}
		}
	}

	return snap, nil
}

// executeTriggersList is the lock-free variant of executeTriggers that uses a
// pre-snapshot trigger list instead of reading c.triggers.
func (c *Catalog) executeTriggersList(ctx context.Context, triggers []*query.CreateTriggerStmt, event string, timing string, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) error {
	for _, trigger := range triggers {
		if trigger.Time != timing {
			continue
		}
		if len(trigger.Body) == 0 {
			continue
		}
		if trigger.Condition != nil {
			resolvedCond := c.resolveTriggerExpr(trigger.Condition, newRow, oldRow, columns)
			result, err := evaluateExpression(c, nil, nil, resolvedCond, nil)
			if err != nil {
				// Fail closed, mirroring the locked executeTriggers: a
				// WHEN-condition evaluation error must fail the statement,
				// never silently drop the trigger's side effects.
				return fmt.Errorf("trigger %s: %w", trigger.Name, err)
			}
			if result == nil {
				continue
			}
			if b, ok := result.(bool); ok && !b {
				continue
			}
			if f, ok := toFloat64(result); ok && f == 0 {
				continue
			}
		}
		if err := c.executeTriggerBody(withTriggerTable(ctx, trigger.Table), trigger.Name, trigger.SQLMode, trigger.Body, newRow, oldRow, columns); err != nil {
			return fmt.Errorf("trigger %s execution failed: %w", trigger.Name, err)
		}
	}
	return nil
}

// executeTriggersListLocking runs executeTriggersList under c.mu shared, for
// the buffered INSERT, which runs without c.mu: trigger bodies run the
// *Locked statement paths, which read the catalog's maps, and ran into
// concurrent DDL (RENAME TABLE rewrote c.tables and c.tableTrees under
// them). The caller must not hold c.mu.
func (c *Catalog) executeTriggersListLocking(ctx context.Context, triggers []*query.CreateTriggerStmt, event string, timing string, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) error {
	if !triggersFire(triggers, timing) {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.executeTriggersList(ctx, triggers, event, timing, newRow, oldRow, columns)
}

// triggersFire reports whether any trigger of the list has a body to run at
// timing.
func triggersFire(triggers []*query.CreateTriggerStmt, timing string) bool {
	for _, trigger := range triggers {
		if trigger.Time == timing && len(trigger.Body) > 0 {
			return true
		}
	}
	return false
}

// checkUniqueConstraintsSnapshot is the lock-free variant that uses a
// pre-snapshot index list instead of iterating c.indexes/c.indexTrees.
func (c *Catalog) checkUniqueConstraintsSnapshot(tree btree.TreeStore, table *TableDef, stmt *query.InsertStmt, rowValues []interface{}, ts *catalogTxnState, idxSnap []indexSnapshot) (bool, error) {
	for i, col := range table.Columns {
		if !col.Unique || rowValues[i] == nil {
			continue
		}
		if err := c.lockUniqueColumnValue(ts, table.Name, col.Name, rowValues[i]); err != nil {
			return false, err
		}
		var duplicateKey []byte
		colLower := strings.ToLower(col.Name)
		found := false
		for _, idx := range idxSnap {
			if !idx.def.Unique || idx.def.prefixKeyed() || len(idx.def.Columns) != 1 || strings.ToLower(idx.def.Columns[0]) != colLower {
				continue
			}
			if idx.tree != nil {
				idxKey := indexColumnKey(idx.def, &table.Columns[i], rowValues[i])
				if pkData, err := idx.tree.Get([]byte(idxKey)); err == nil {
					duplicateKey = append([]byte(nil), pkData...)
				}
			}
			found = true
			break
		}
		if !found {
			// Read-your-writes: pending writes in this txn supersede the committed
			// tree. The pending value is checked here (skipping soft-deletes), and
			// the committed scan below skips any key overridden by a pending write —
			// so a row deleted earlier in this txn frees its unique value for reuse.
			var pendingMap *pendingTreeWrites
			if ts != nil {
				pendingMap = ts.getPendingWriteMap()[stmt.Table]
			}
			for _, pw := range pendingMap.all() {
				existingRow, live, err := decodeLiveRow(pw.Value, len(table.Columns))
				if err != nil {
					return false, fmt.Errorf("failed to decode pending row for UNIQUE check on table %s: %w", stmt.Table, err)
				}
				if !live {
					continue
				}
				if len(existingRow) > i && columnValuesEqual(&table.Columns[i], rowValues[i], existingRow[i]) {
					if ignoresDuplicate(stmt, []string{col.Name}) {
						noteWarning(duplicateColumnError(table.Name, col.Name, rowValues[i]))
						return true, nil
					}
					return false, duplicateColumnError(table.Name, col.Name, rowValues[i])
				}
			}
			iter, err := tree.Scan(nil, nil)
			if err != nil {
				return false, fmt.Errorf("failed to scan table for UNIQUE check: %w", err)
			}
			for iter.HasNext() {
				k, existingData, err := iter.Next()
				if err != nil {
					iter.Close()
					return false, fmt.Errorf("failed to read row during UNIQUE check on table %s: %w", stmt.Table, err)
				}
				if overridden := pendingMap.has(string(k)); overridden {
					continue // pending value supersedes committed (handled above)
				}
				existingRow, live, err := decodeLiveRow(existingData, len(table.Columns))
				if err != nil {
					iter.Close()
					return false, fmt.Errorf("failed to decode row during UNIQUE check on table %s: %w", stmt.Table, err)
				}
				if !live {
					continue
				}
				if len(existingRow) > i && columnValuesEqual(&table.Columns[i], rowValues[i], existingRow[i]) {
					duplicateKey = k
					break
				}
			}
			iter.Close()
		}
		if duplicateKey != nil {
			if ignoresDuplicate(stmt, []string{col.Name}) {
				noteWarning(duplicateColumnError(table.Name, col.Name, rowValues[i]))
				return true, nil
			} else if stmt.ConflictAction == query.ConflictReplace {
				var deletedIndexEntries []deletedIndexEntry
				oldData, getErr := tree.Get(duplicateKey)
				if getErr == nil {
					oldRow, decErr := decodeRow(oldData, len(table.Columns))
					if decErr == nil {
						for _, idx := range idxSnap {
							if idx.def.TableName != stmt.Table || len(idx.def.Columns) == 0 {
								continue
							}
							if idx.tree == nil {
								continue
							}
							deletedEntry, err := deleteIndexEntryForRowTracked(idx.name, table, idx.def, idx.tree, oldRow, duplicateKey)
							if err != nil {
								if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
									return false, fmt.Errorf("failed to delete from index %s: %w; failed to restore deleted index entries: %v", idx.name, err, restoreErr)
								}
								return false, fmt.Errorf("failed to delete from index %s: %w", idx.name, err)
							}
							if deletedEntry != nil {
								deletedIndexEntries = append(deletedIndexEntries, *deletedEntry)
							}
						}
					}
				}
				if err := deleteRowKey(tree, duplicateKey); err != nil {
					if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
						return false, fmt.Errorf("failed to delete duplicate row: %w; failed to restore deleted index entries: %v", err, restoreErr)
					}
					return false, fmt.Errorf("failed to delete duplicate row: %w", err)
				}
				c.noteReplaceEviction()
				return false, nil
			}
			return false, duplicateColumnError(table.Name, col.Name, rowValues[i])
		}
	}
	return false, nil
}

func deleteRowKey(tree btree.TreeStore, key []byte) error {
	if bt, ok := tree.(*btree.BTree); ok {
		return bt.DeleteString(string(key))
	}
	return tree.Delete(key)
}

type deletedIndexEntry struct {
	indexName string
	tree      btree.TreeStore
	key       []byte
	value     []byte
}

func deleteIndexEntryForRowTracked(indexName string, table *TableDef, idxDef *IndexDef, idxTree btree.TreeStore, row []interface{}, rowKey []byte) (*deletedIndexEntry, error) {
	indexKey, ok := buildCompositeIndexKey(table, idxDef, row)
	if !ok {
		return nil, nil
	}
	var storageKey []byte
	if idxDef.Unique {
		storageKey = []byte(indexKey)
	} else {
		storageKey = []byte(indexKey + "\x00" + string(rowKey))
	}
	if err := idxTree.Delete(storageKey); err != nil {
		return nil, err
	}
	return &deletedIndexEntry{
		indexName: indexName,
		tree:      idxTree,
		key:       append([]byte(nil), storageKey...),
		value:     append([]byte(nil), rowKey...),
	}, nil
}

func restoreDeletedIndexEntries(entries []deletedIndexEntry) error {
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if entry.tree == nil {
			continue
		}
		if err := entry.tree.Put(entry.key, entry.value); err != nil {
			if entry.indexName != "" {
				return fmt.Errorf("%s: %w", entry.indexName, err)
			}
			return err
		}
	}
	return nil
}

// buildBufferedInsertIndexesSnapshot is the lock-free variant that uses a
// pre-snapshot index list instead of iterating c.indexes/c.indexTrees.
func (c *Catalog) buildBufferedInsertIndexesSnapshot(table *TableDef, stmt *query.InsertStmt, key string, rowValues []interface{}, ts *catalogTxnState, idxSnap []indexSnapshot) ([]PendingIndexUpdate, bool, error) {
	var idxUpdates []PendingIndexUpdate
	for _, idx := range idxSnap {
		if idx.def.TableName != stmt.Table || len(idx.def.Columns) == 0 {
			continue
		}
		indexKey, ok := buildCompositeIndexKey(table, idx.def, rowValues)
		if !ok || indexKey == "" {
			continue
		}
		if idx.def.Unique && idx.tree != nil {
			idxVal, err := idx.tree.Get([]byte(indexKey))
			c.recordManagerReadTs(ts, idx.name, indexKey, idxVal, nil)
			// A committed slot counts only if it was not freed by a pending delete
			// in this txn; a pending insert always counts (read-your-writes).
			netState := c.indexKeyPendingState(idx.name, indexKey)
			if (err == nil && netState != -1) || netState == 1 {
				if ignoresDuplicate(stmt, idx.def.Columns) {
					noteWarning(duplicateIndexRowError(table, idx.def, idx.name, indexKey, rowValues))
					return nil, true, nil
				}
				return nil, false, duplicateIndexRowError(table, idx.def, idx.name, indexKey, rowValues)
			}
		}
		var idxStorageKey string
		if idx.def.Unique {
			idxStorageKey = indexKey
		} else {
			idxStorageKey = indexKey + "\x00" + key
		}
		idxUpdates = append(idxUpdates, PendingIndexUpdate{
			IndexName: idx.name,
			Key:       idxStorageKey,
			Value:     []byte(key),
			Unique:    idx.def.Unique,
		})
	}
	return idxUpdates, false, nil
}

func foreignKeyValuesForRow(table *TableDef, fk ForeignKeyDef, row []interface{}) ([]interface{}, bool) {
	values := make([]interface{}, len(fk.Columns))
	for i, colName := range fk.Columns {
		colIdx := table.GetColumnIndex(colName)
		if colIdx < 0 || colIdx >= len(row) {
			return nil, true
		}
		values[i] = row[colIdx]
		if values[i] == nil {
			return nil, true
		}
	}
	return values, false
}

func foreignKeyColumnsChanged(table *TableDef, fk ForeignKeyDef, oldRow, newRow []interface{}) bool {
	for _, colName := range fk.Columns {
		colIdx := table.GetColumnIndex(colName)
		if colIdx < 0 || colIdx >= len(newRow) {
			continue
		}
		if colIdx >= len(oldRow) || compareValues(newRow[colIdx], oldRow[colIdx]) != 0 {
			return true
		}
	}
	return false
}

func referencedColumnsForTable(refTable *TableDef, fk ForeignKeyDef) []string {
	if len(fk.ReferencedColumns) > 0 {
		return fk.ReferencedColumns
	}
	if refTable == nil {
		return nil
	}
	return refTable.PrimaryKey
}

func rowMatchesReferencedValues(refTable *TableDef, row []interface{}, refColumns []string, values []interface{}) bool {
	if len(refColumns) != len(values) {
		return false
	}
	for i, refCol := range refColumns {
		refColIdx := refTable.GetColumnIndex(refCol)
		if refColIdx < 0 || refColIdx >= len(row) || compareValues(values[i], row[refColIdx]) != 0 {
			return false
		}
	}
	return true
}

// referencedRowFoundByPK reports whether the referenced row is found by a
// point lookup when refColumns are the referenced table's primary key: in
// the transaction's pending writes first, then in the tree. Every child
// INSERT and FK-changing UPDATE used to scan the whole parent table. A
// miss is not conclusive (a key written in an older format, a value of
// another type): callers fall back to the scan, which only runs for
// statements that are about to fail.
func referencedRowFoundByPK(refTable *TableDef, refTree btree.TreeStore, pending *pendingTreeWrites, refColumns []string, values []interface{}) bool {
	if refTable.Partition != nil || len(refColumns) != len(refTable.PrimaryKey) {
		return false
	}
	probe := make([]interface{}, len(refTable.Columns))
	for i, col := range refColumns {
		if !containsFold(refTable.PrimaryKey, col) {
			return false
		}
		colIdx := refTable.GetColumnIndex(col)
		if colIdx < 0 || values[i] == nil {
			return false
		}
		v, ok := coerceValueForColumnType(values[i], refTable.Columns[colIdx].Type)
		if !ok {
			return false
		}
		probe[colIdx] = v
	}
	key, ok := buildCompositePK(refTable, probe)
	if !ok {
		return false
	}
	var data []byte
	if pw, isPending := pending.get(key); isPending {
		data = pw.Value
	} else {
		var err error
		if data, err = refTree.Get([]byte(key)); err != nil {
			return false
		}
	}
	row, live, err := decodeLiveRow(data, len(refTable.Columns))
	return err == nil && live && rowMatchesReferencedValues(refTable, row, refColumns, values)
}

func referencedRowExistsSnapshot(refTable *TableDef, refTree btree.TreeStore, pendingParents *pendingTreeWrites, refColumns []string, values []interface{}) (bool, error) {
	if refTable == nil || refTree == nil {
		return false, nil
	}
	if len(refColumns) == 0 {
		refColumns = refTable.PrimaryKey
	}
	if len(refColumns) != len(values) {
		return false, fmt.Errorf("referenced column count (%d) does not match value count (%d)", len(refColumns), len(values))
	}
	if referencedRowFoundByPK(refTable, refTree, pendingParents, refColumns, values) {
		return true, nil
	}
	for _, pw := range pendingParents.all() {
		refRow, live, err := decodeLiveRow(pw.Value, len(refTable.Columns))
		if err != nil {
			return false, err
		}
		if !live {
			continue
		}
		if rowMatchesReferencedValues(refTable, refRow, refColumns, values) {
			return true, nil
		}
	}
	refIter, err := refTree.Scan(nil, nil)
	if err != nil {
		return false, err
	}
	defer refIter.Close()
	for refIter.HasNext() {
		refKey, refData, err := refIter.Next()
		if err != nil {
			return false, err
		}
		if overridden := pendingParents.has(string(refKey)); overridden {
			continue
		}
		refRow, live, err := decodeLiveRow(refData, len(refTable.Columns))
		if err != nil {
			return false, err
		}
		if !live {
			continue
		}
		if rowMatchesReferencedValues(refTable, refRow, refColumns, values) {
			return true, nil
		}
	}
	return false, nil
}

// checkForeignKeyConstraintsSnapshot is the lock-free variant that uses
// pre-snapshot referenced tables instead of reading c.tables/c.tableTrees.
func (c *Catalog) checkForeignKeyConstraintsSnapshot(table *TableDef, rowValues []interface{}, ts *catalogTxnState, fkRefs map[string]fkSnapshot) error {
	for _, fk := range c.enforcedForeignKeys(table) {
		fkValues, skip := foreignKeyValuesForRow(table, fk, rowValues)
		if skip || selfUpdatedRowSatisfiesForeignKey(table, fk, rowValues, fkValues) {
			// A row referencing itself (INSERT INTO t (id, parent)
			// VALUES (5, 5)) satisfies its key, as in InnoDB.
			continue
		}
		refSnap, ok := fkRefs[fk.ReferencedTable]
		if !ok || refSnap.tree == nil {
			// The parent table is gone (dropped with FOREIGN_KEY_CHECKS=0):
			// MySQL's 1452 for the constraint, as for a missing parent row.
			return childForeignKeyError(table, fk, "FOREIGN KEY constraint failed: referenced table not found")
		}
		var pendingParents *pendingTreeWrites
		if ts != nil {
			pendingParents = ts.getPendingWriteMap()[fk.ReferencedTable]
		}
		refColumns := referencedColumnsForTable(refSnap.table, fk)
		found, err := referencedRowExistsSnapshot(refSnap.table, refSnap.tree, pendingParents, refColumns, fkValues)
		if err != nil {
			return fmt.Errorf("FOREIGN KEY constraint failed: failed to scan referenced table %s: %w", fk.ReferencedTable, err)
		}
		if !found {
			return childForeignKeyError(table, fk, fmt.Sprintf("FOREIGN KEY constraint failed: key %v not found in referenced table %s", fkValues, fk.ReferencedTable))
		}
		c.lockParentRead(ts, refSnap.table, refSnap.tree, pendingParents, refColumns, fkValues)
	}
	return nil
}

// resolvePKConflictSnapshot is the lock-free variant of resolvePKConflict.
// It is identical because it only uses the provided tree and table.
func (c *Catalog) resolvePKConflictSnapshot(tree btree.TreeStore, table *TableDef, stmt *query.InsertStmt, key string, pkTrees ...tableTreeSnapshot) (bool, error) {
	return c.resolvePKConflict(tree, table, stmt, key, pkTrees...)
}

// validateInsertRowSnapshot is the lock-free variant of validateInsertRow.
func (c *Catalog) validateInsertRowSnapshot(table *TableDef, tree btree.TreeStore, stmt *query.InsertStmt, rowValues []interface{}, args []interface{}, compositePK bool, key string, ts *catalogTxnState, idxSnap []indexSnapshot, fkRefs map[string]fkSnapshot) (string, bool, error) {
	if err := c.computeGeneratedColumns(table, rowValues); err != nil {
		return key, false, err
	}
	for i, col := range table.Columns {
		if col.NotNull && !col.AutoIncrement && rowValues[i] == nil && !insertNullToImplicitDefault(table, rowValues, i) {
			return key, false, fmt.Errorf("NOT NULL constraint failed: column '%s' cannot be null", col.Name)
		}
	}
	if err := enforceColumnTypes(table, rowValues); err != nil {
		return key, false, c.firstAssignmentError(table, insertColumnList(stmt), rowValues, nil, args, err)
	}
	if compositePK {
		compositeKey, ok := buildCompositePK(table, rowValues)
		if !ok {
			return key, false, fmt.Errorf("composite PRIMARY KEY columns must all be non-null")
		}
		key = compositeKey
	}
	skipRow, err := c.checkUniqueConstraintsSnapshot(tree, table, stmt, rowValues, ts, idxSnap)
	if err != nil {
		return key, false, err
	}
	if skipRow {
		return key, true, nil
	}
	if err := c.checkInsertConstraints(table, rowValues, nil); err != nil {
		// A value the ENUM or UNSIGNED type refuses is reported in the
		// statement's column order, before any CHECK constraint.
		err = c.firstAssignmentError(table, insertColumnList(stmt), rowValues, nil, nil, err)
		return key, ignoresViolations(stmt), ignorableViolation(stmt, err)
	}
	if err := c.checkForeignKeyConstraintsSnapshot(table, rowValues, ts, fkRefs); err != nil {
		return key, ignoresViolations(stmt), ignorableViolation(stmt, err)
	}
	if doNothing(stmt) && len(stmt.OnConflict.Columns) > 0 {
		for _, idx := range idxSnap {
			if c.conflictsWithTargetIndex(table, stmt.OnConflict.Columns, rowValues, ts, idx) {
				return key, true, nil
			}
		}
	}
	return key, false, nil
}

// A row can violate several keys. Check the named index before reporting
// a different duplicate, so the result does not depend on index order.
func (c *Catalog) conflictsWithTargetIndex(table *TableDef, target []string, row []interface{}, ts *catalogTxnState, idx indexSnapshot) bool {
	if !idx.def.Unique || idx.tree == nil || !matchesConflictKey(target, idx.def.Columns) {
		return false
	}
	key, ok := buildCompositeIndexKey(table, idx.def, row)
	if !ok || key == "" {
		return false
	}
	value, err := idx.tree.Get([]byte(key))
	if ts != nil {
		c.recordManagerReadTs(ts, idx.name, key, value, nil)
	}
	state := c.indexKeyPendingState(idx.name, key)
	if state == 1 || (err == nil && state != -1) {
		noteWarning(duplicateIndexRowError(table, idx.def, idx.name, key, row))
		return true
	}
	return false
}

func doNothing(stmt *query.InsertStmt) bool {
	return stmt.OnConflict != nil && stmt.OnConflict.DoUpdate == nil
}

// An explicit conflict target names a complete key, in any order.
func matchesConflictKey(target, key []string) bool {
	if len(target) != len(key) {
		return false
	}
	for _, col := range key {
		if !slices.ContainsFunc(target, func(name string) bool { return strings.EqualFold(name, col) }) {
			return false
		}
	}
	return true
}

func ignoresDuplicate(stmt *query.InsertStmt, key []string) bool {
	if stmt.ConflictAction != query.ConflictIgnore {
		return false
	}
	return !doNothing(stmt) || len(stmt.OnConflict.Columns) == 0 || matchesConflictKey(stmt.OnConflict.Columns, key)
}

// ignoresViolations reports whether stmt is INSERT IGNORE, which skips a
// row that fails a CHECK or FOREIGN KEY constraint (MySQL makes the error
// a warning) as it skips one with a duplicate key.
func ignoresViolations(stmt *query.InsertStmt) bool {
	return stmt.ConflictAction == query.ConflictIgnore && !doNothing(stmt)
}

// ignoredPartitionMiss reports whether INSERT IGNORE skips a row that no
// partition takes (1526) or that leaves the PARTITION (...) set it names
// (1748), noting the error as a warning, as MySQL does.
func ignoredPartitionMiss(stmt *query.InsertStmt, err error) bool {
	if !ignoresViolations(stmt) || !IsPartitionMiss(err) {
		return false
	}
	noteWarning(err)
	return true
}

// IsPartitionMiss reports whether err is 1526 (no partition takes a row)
// or 1748 (a row outside the statement's PARTITION (...) set).
func IsPartitionMiss(err error) bool {
	return err != nil && (strings.HasPrefix(err.Error(), "Table has no partition for value") || errors.Is(err, errRowNotInPartitionSet))
}

// ignorableViolation is err, or nil under INSERT IGNORE.
func ignorableViolation(stmt *query.InsertStmt, err error) error {
	if ignoresViolations(stmt) {
		noteWarning(err)
		return nil
	}
	return err
}

// insertBufferedLocked executes the buffered INSERT path without holding Catalog.mu.
// All required metadata is passed via snap.
func (c *Catalog) insertBufferedLocked(ctx context.Context, stmt *query.InsertStmt, args []interface{}, snap *insertSnapshot) (_, _ int64, retErr error) {
	table := snap.table
	tree := snap.tree
	ts := c.getCurrentTxn()
	txnActive := ts != nil && ts.txnActive
	if ts != nil {
		// This path runs without c.mu: give the transaction's tree cache the
		// snapshot's trees so appendPendingWriteTs never reads c.tableTrees
		// or c.indexTrees, which DDL writes concurrently.
		if ts.treeCache == nil {
			ts.treeCache = make(map[string]btree.TreeStore, 4)
		}
		cache := func(name string, tree btree.TreeStore) {
			if tree != nil && ts.treeCache[name] == nil {
				ts.treeCache[name] = tree
			}
		}
		cache(snap.treeName, snap.tree)
		for _, pt := range snap.pkTrees {
			cache(pt.name, pt.tree)
		}
		for _, idx := range snap.indexes {
			cache(indexCacheKey(idx.name), idx.tree)
		}
	}

	stmt = c.insertWithVisibleColumns(stmt, table)
	numInsertCols := len(stmt.Columns)
	if numInsertCols == 0 {
		numInsertCols = len(table.Columns)
	}
	var insertColIndicesBuf [8]int
	var insertColIndices []int
	var insertColumns []string
	if len(stmt.Columns) > 0 {
		insertColumns = stmt.Columns
		n := len(stmt.Columns)
		if n <= 8 {
			insertColIndices = insertColIndicesBuf[:n]
		} else {
			insertColIndices = make([]int, n)
		}
		for i, colName := range stmt.Columns {
			if table.GetColumnIndex(colName) < 0 {
				return 0, 0, fmt.Errorf("Unknown column '%s' in 'field list'", colName) //nolint:staticcheck // MySQL's message (1054)
			}
			insertColIndices[i] = table.GetColumnIndex(colName)
		}
		if err := repeatedInsertColumn(stmt.Columns, insertColIndices); err != nil {
			return 0, 0, err
		}
	}

	rowsAffected := int64(0)
	autoIncValue := int64(0)
	// firstAutoInc is the statement's LAST_INSERT_ID: MySQL reports the
	// first AUTO_INCREMENT value a multi-row INSERT generated (clients
	// such as GORM and Sequelize number the rows from it).
	firstAutoInc := int64(0)
	valueRows := insertValueSource{values: stmt.Values}
	if stmt.Select != nil {
		c.mu.RLock()
		copies := c.insertSelectFieldCopies(stmt)
		c.mu.RUnlock()
		defer bindFieldCopies(table.Name, copies)()
	}
	streamed := stmt.Select != nil && c.insertSelectStreams(stmt, table, snap)
	if stmt.Select != nil && !streamed {
		// This path runs without c.mu; the query reads the catalog's maps
		// (a DDL writes them), as every SELECT does, under it.
		var err error
		c.mu.RLock()
		valueRows.sel, err = c.selectInsertRows(stmt, numInsertCols, args)
		c.mu.RUnlock()
		if err != nil {
			return 0, 0, err
		}
	}

	// AUTO_INCREMENT values are not given back on ROLLBACK (as in MySQL,
	// a rollback leaves a gap: concurrent transactions may have taken
	// higher values meanwhile, and lowering the counter handed those out
	// again), so the transaction records no undo entry for the counter;
	// it recorded one per INSERT statement, 712 bytes each.
	savedAutoIncSeq := atomic.LoadInt64(&table.AutoIncSeq)

	var stmtInserts []stmtInsertEntry
	var insertedRows [][]interface{}
	var insertErr error
	pendingWriteStartPos := 0
	if ts != nil {
		pendingWriteStartPos = ts.pendingLen()
	}
	rollbackInsertErr := func(err error) (int64, int64, error) {
		if ts != nil {
			ts.truncatePending(pendingWriteStartPos)
		}
		if rbErr := c.rollbackStatementInserts(tree, table, stmtInserts, savedAutoIncSeq); rbErr != nil {
			err = fmt.Errorf("%w; rollback failed: %v", err, rbErr)
		}
		if !txnActive {
			return 0, 0, err
		}
		// Each applied row's undoInsert, which rollbackStatementInserts
		// has already reversed.
		undoToRemove := len(stmtInserts)
		var undoLog []undoEntry
		if ts != nil {
			undoLog = ts.undoLog
		}
		if len(undoLog) >= undoToRemove {
			c.truncateUndoLog(len(undoLog) - undoToRemove)
		}
		return 0, 0, err
	}

	needsInsertedRows := len(stmt.Returning) > 0 || len(snap.triggers) > 0
	compositePK := len(table.PrimaryKey) > 1

	defer setWarningRow(0)
	records := claimInsertRecords(ctx, stmt)
	ignored := newAutoIncrementReservation(stmt, table)
	defer func() { ignored.finish(retErr) }()
	var raise explicitAutoRaise
	defer func() {
		if retErr != nil {
			raise.undo() // the failing row was not stored
		}
	}()
	// runRows inserts value rows; base counts the rows before them (a
	// streamed INSERT ... SELECT runs it per batch, warnings name the row).
	runRows := func(valueRows insertValueSource, base int) {
		for rowIdx := 0; rowIdx < valueRows.len(); rowIdx++ {
			valueRow := valueRows.row(rowIdx)
			setWarningColumns(stmt, table, stmt.Columns) // a trigger's statement may have changed it
			setWarningRow(base + rowIdx + 1)
			if records != nil {
				records.N++
			}
			raise.keep() // the previous row was stored
			autoIncValue = 0
			valueRow = c.pinPrimaryKeyValue(table, insertColIndices, numInsertCols, valueRow, args)
			if len(valueRow) != numInsertCols {
				// Only `INSERT ... DEFAULT VALUES` may omit values. A short value
				// list without an explicit column list is rejected (as MySQL does):
				// the previous AUTO_INCREMENT relaxation positionally misaligned the
				// row — e.g. `INSERT INTO t VALUES ('alice')` on t(id AUTO_INCREMENT,
				// name) stored 'alice' in id and NULLed name (silent corruption).
				defaultValuesRow := len(valueRow) == 0 && len(stmt.Columns) == 0
				if !defaultValuesRow {
					insertErr = fmt.Errorf("INSERT has %d columns but %d values", numInsertCols, len(valueRow))
					break
				}
			}

			var key string
			hasPrimaryKey := false
			if !compositePK {
				for _, pkColName := range table.PrimaryKey {
					valueIdx := -1
					if insertColIndices != nil {
						for i, tci := range insertColIndices {
							if tci >= 0 && strings.EqualFold(table.Columns[tci].Name, pkColName) {
								valueIdx = i
								break
							}
						}
					} else {
						for i := 0; i < numInsertCols && i < len(table.Columns); i++ {
							if strings.EqualFold(table.Columns[i].Name, pkColName) {
								valueIdx = i
								break
							}
						}
					}
					if valueIdx < 0 || valueIdx >= len(valueRow) {
						continue
					}
					hasPrimaryKey = true
					if c.generatesAutoIncrement(table, pkColName, valueRow[valueIdx], args) {
						continue // 0 or NULL: the next AUTO_INCREMENT value
					}
					if k, ok := c.textPrimaryKey(table, pkColName, valueRow[valueIdx], args); ok {
						key = k
					} else if numLit, ok := valueRow[valueIdx].(*query.NumberLiteral); ok {
						k, iv, whole := numberLiteralPKKey(numLit)
						key = k
						if whole && !nonKeyAutoIncrement(table) {
							raise.raise(table, iv)
						}
					} else {
						val, err := evaluateExpression(c, nil, nil, valueRow[valueIdx], args)
						if ci := table.GetColumnIndex(pkColName); ci >= 0 {
							val = hexForColumn(valueRow[valueIdx], &table.Columns[ci], val)
							val = numericPrimaryKeyValue(&table.Columns[ci], val)
						}
						if err == nil && val != nil {
							if strVal, ok := toString(val); ok {
								key = "S:" + strVal
							} else if k, iv, whole, ok := numericPKKey(val); ok {
								key = k
								if whole && !nonKeyAutoIncrement(table) {
									raise.raise(table, iv)
								}
							}
						}
					}
				}
			} else {
				hasPrimaryKey = true
			}

			if !compositePK && (!hasPrimaryKey || key == "") {
				next, nextErr := nextAutoIncrement(table)
				if nextErr != nil {
					insertErr = nextErr
					break
				}
				autoIncValue = cappedAutoIncrement(table, next)
				ignored.generated(autoIncValue)
				key = formatKey(autoIncValue)
			} else if compositePK || nonKeyAutoIncrement(table) {
				autoIncValue = c.compositeAutoIncrement(table, insertColIndices, valueRow, args)
			}

			var rowValues []interface{}
			triggerKeyed := false
			if n := len(table.Columns); n <= 8 && ts != nil {
				rowValues = ts.rowBuf[:n]
			} else {
				rowValues = make([]interface{}, n)
			}
			if buildErr := c.buildInsertRow(table, insertColIndices, insertColumns, valueRow, args, autoIncValue, rowValues, len(snap.triggers) == 0); buildErr != nil {
				c.releaseAutoIncrement(table, autoIncValue)
				insertErr = buildErr
				break
			}
			// BEFORE INSERT triggers run before the row is checked and encoded,
			// as in MySQL, so SET NEW.col changes what is validated and stored.
			if len(snap.triggers) > 0 {
				// A trigger body's own INSERT reuses ts.rowBuf.
				rowValues = append([]interface{}(nil), rowValues...)
				keyBefore := singlePrimaryKeyValue(table, rowValues)
				slot := autoIncrementTriggerSlot(table, rowValues, autoIncValue)
				if trigErr := c.executeTriggersListLocking(ctx, snap.triggers, "INSERT", "BEFORE", rowValues, nil, table.Columns); trigErr != nil {
					// The row was never written: InnoDB has not used its value.
					c.releaseAutoIncrement(table, autoIncValue)
					insertErr = fmt.Errorf("BEFORE INSERT trigger failed: %w", trigErr)
					break
				}
				if v := c.autoIncrementAfterTriggers(table, rowValues, slot, autoIncValue, &raise); v != autoIncValue {
					ignored.ungenerated(autoIncValue)
					autoIncValue = v
				}
				triggerKeyed = singlePrimaryKeyChanged(table, rowValues, keyBefore)
				if repErr := replaceConflictsAfterTriggers(ctx, table.Name, rowValues); repErr != nil {
					// REPLACE met its conflict: InnoDB raised the counter
					// to the explicit key before deleting the rows in the
					// way, and keeps it when the delete fails.
					raise.keep()
					insertErr = repErr
					break
				}
			}

			if allowed, rlsErr := c.checkRowCheckLocked(ctx, stmt.Table, table.Columns, rowValues, security.PolicyInsert); rlsErr != nil {
				insertErr = fmt.Errorf("RLS policy check failed for INSERT: %w", rlsErr)
				break
			} else if !allowed {
				insertErr = fmt.Errorf("RLS policy denied INSERT on table '%s'", stmt.Table)
				break
			}

			var skipRow bool
			// Each row goes to its own partition: routing every row of a
			// multi-row INSERT by the first row's value put rows into the
			// wrong partition trees.
			rowTree, rowTreeName := tree, snap.treeName
			if table.Partition != nil {
				var routeErr error
				if rowTree, rowTreeName, routeErr = c.partitionTreeForRow(table, rowValues); routeErr == nil {
					routeErr = checkInsertPartitions(table, stmt, rowTreeName)
				}
				if routeErr != nil {
					if ignoredPartitionMiss(stmt, routeErr) {
						ignored.skip(c, autoIncValue)
						raise.undo()
						continue
					}
					insertErr = routeErr
					break
				}
			}
			// A key a BEFORE INSERT trigger set is built from the stored row.
			key, skipRow, insertErr = c.validateInsertRowSnapshot(table, rowTree, stmt, rowValues, args, compositePK || triggerKeyed, key, ts, snap.indexes, snap.fkRefs)
			captureProposedRow(ctx, table.Name, rowValues)
			if insertErr != nil {
				c.releaseAutoIncrementOnCheck(table, autoIncValue, insertErr)
				if refusedBeforeWrite(insertErr) {
					ignored.ungenerated(autoIncValue) // no value allocated
				}
				break
			}
			if k, ok := c.defaultPrimaryKeyKey(table, rowValues, hasPrimaryKey, compositePK, autoIncValue); ok {
				key, autoIncValue = k, 0
			}
			if skipRow {
				ignored.skip(c, autoIncValue) // as on the direct path
				raise.undo()
				continue
			}

			var valueData []byte
			if ts != nil {
				var err error
				valueData, err = ts.encodeRowInArena(rowValues, time.Now().Unix())
				if err != nil {
					insertErr = err
					break
				}
			} else {
				var err error
				valueData, err = encodeVersionedRow(rowValues, nil)
				if err != nil {
					insertErr = err
					break
				}
			}

			if skip, err := c.resolvePKConflictSnapshot(rowTree, table, stmt, key, snap.pkTrees...); err != nil {
				insertErr = err
				break
			} else if skip {
				continue
			}
			if c.keyInPendingWrites(rowTreeName, key, len(table.Columns)) {
				if ignoresDuplicate(stmt, table.PrimaryKey) {
					noteWarning(duplicatePrimaryKeyError(table.Name, key))
					continue
				}
				insertErr = duplicatePrimaryKeyError(table.Name, key)
				break
			}

			readAbsent := false
			if table.Partition != nil {
				for _, partitionTree := range snap.pkTrees {
					var existingValue []byte
					if bt, ok := partitionTree.tree.(*btree.BTree); ok {
						existingValue, _ = bt.GetString(key)
					} else {
						existingValue, _ = partitionTree.tree.Get([]byte(key))
					}
					c.recordManagerReadTs(ts, partitionTree.name, key, existingValue, partitionTree.tree)
				}
			} else {
				var existingValue []byte
				if bt, ok := rowTree.(*btree.BTree); ok {
					existingValue, _ = bt.GetString(key)
				} else {
					existingValue, _ = rowTree.Get([]byte(key))
				}
				if existingValue == nil && ts.absentReadOnWrite(rowTreeName, key, rowTree) {
					readAbsent = true
				} else {
					c.recordManagerReadTs(ts, rowTreeName, key, existingValue, rowTree)
				}
			}

			idxUpdates, skipRow, idxErr := c.buildBufferedInsertIndexesSnapshot(table, stmt, key, rowValues, ts, snap.indexes)
			if idxErr != nil {
				insertErr = idxErr
				break
			}
			if skipRow {
				ignored.skip(c, autoIncValue) // an ignored row
				raise.undo()
				continue
			}

			if bufErr := c.appendPendingWriteTs(ts, PendingWrite{
				TreeName:     rowTreeName,
				Key:          key,
				Value:        valueData,
				IndexUpdates: idxUpdates,
				readAbsent:   readAbsent,
			}); bufErr != nil {
				insertErr = bufErr
				break
			}

			var rowCopy []interface{}
			if needsInsertedRows {
				rowCopy = make([]interface{}, len(rowValues))
				copy(rowCopy, rowValues)
				insertedRows = append(insertedRows, rowCopy)
			}
			if firstAutoInc == 0 {
				firstAutoInc = autoIncValue
			}
			noteExplicitInsertID(ctx, table, rowValues, autoIncValue)
			raiseUnsignedAutoIncrement(table, rowValues)
			rowsAffected++
			// AFTER INSERT triggers fire for each row once it is inserted, as
			// in MySQL, so a trigger reading the table sees the rows inserted
			// so far, not the whole statement's.
			if len(snap.triggers) > 0 {
				if trigErr := c.executeTriggersListLocking(ctx, snap.triggers, "INSERT", "AFTER", rowCopy, nil, table.Columns); trigErr != nil {
					insertErr = fmt.Errorf("AFTER INSERT trigger failed: %w", trigErr)
					break
				}
			}
		}
	}
	if streamed {
		if err := c.streamInsertSelect(stmt, numInsertCols, args, &insertErr, runRows); err != nil && insertErr == nil {
			insertErr = err
		}
	} else {
		runRows(valueRows, 0)
	}

	if insertErr != nil {
		return rollbackInsertErr(insertErr)
	}

	var returningRows [][]interface{}
	var returningCols []string
	if len(stmt.Returning) > 0 && rowsAffected > 0 {
		for _, insertedRow := range insertedRows {
			returningRow, cols, err := c.evaluateReturning(stmt.Returning, insertedRow, table, args)
			if err != nil {
				return rollbackInsertErr(fmt.Errorf("RETURNING clause failed: %w", err))
			}
			returningRows = append(returningRows, returningRow)
			if returningCols == nil {
				returningCols = cols
			}
		}
	}

	c.invalidateQueryCache(stmt.Table)

	c.storeDMLReturning(ctx, table, stmt.Returning, returningRows, returningCols)

	if rowsAffected > 0 {
		c.ensureVacuumMaps()
		c.vacuumMu.Lock()
		c.liveTuples[stmt.Table] += rowsAffected
		c.vacuumMu.Unlock()
	}

	return reportedInsertID(table, firstAutoInc), rowsAffected, nil
}

// zeroPadding is a lookup table for common zero-padding lengths (0-20).
var zeroPadding = [21]string{
	"",
	"0",
	"00",
	"000",
	"0000",
	"00000",
	"000000",
	"0000000",
	"00000000",
	"000000000",
	"0000000000",
	"00000000000",
	"000000000000",
	"0000000000000",
	"00000000000000",
	"000000000000000",
	"0000000000000000",
	"00000000000000000",
	"000000000000000000",
	"0000000000000000000",
	"00000000000000000000",
}

// formatKeyCache pre-computes zero-padded keys for the most common auto-increment
// values (0..9999). This eliminates the strconv.FormatInt allocation for the
// vast majority of single-row INSERT workloads.
const formatKeyCacheSize = 100000

var formatKeyCache [formatKeyCacheSize]string

func init() {
	for i := 0; i < formatKeyCacheSize; i++ {
		v := int64(i)
		s := strconv.FormatInt(v, 10)
		if n := 20 - len(s); n > 0 {
			formatKeyCache[i] = zeroPadding[n] + s
		} else {
			formatKeyCache[i] = s
		}
	}
}

// formatKey formats int64 as zero-padded string (20 digits) for consistent key ordering.
func formatKey(pkVal int64) string {
	if pkVal >= 0 && pkVal < formatKeyCacheSize {
		return formatKeyCache[pkVal]
	}
	s := strconv.FormatInt(pkVal, 10)
	if n := 20 - len(s); n > 0 {
		return zeroPadding[n] + s
	}
	return s
}

// formatFloatKey builds the B-tree key for a numeric primary key value. A whole
// number uses the integer key (preserving on-disk format and the AUTO_INCREMENT
// interaction); a fractional value uses an "F:"-tagged exact float string so
// distinct floats (e.g. 1.2 and 1.8) do NOT collide on int64(value) — which
// previously truncated them to the same key, causing spurious UNIQUE failures /
// silent overwrites. It must stay consistent with serializePK's float branch.
// Returns (key, intValue, isWholeNumber).
func formatFloatKey(f float64) (string, int64, bool) {
	if f == float64(int64(f)) {
		iv := int64(f)
		return formatKey(iv), iv, true
	}
	return "F:" + strconv.FormatFloat(f, 'g', -1, 64), 0, false
}

// numericPKKey is the table key of a numeric primary key value: an
// integer exactly, other numbers through formatFloatKey. Integers went
// through a float64 too, so a BIGINT key past 2^53 given as a string
// ('10020000000000003', Apache Answer's ids) was stored under its
// neighbour's key: lookups by its value missed the row, and the next id
// two away failed with a false duplicate key.
func numericPKKey(val interface{}) (string, int64, bool, bool) {
	if n, ok := exactIntegerValue(val); ok {
		return formatKey(n), n, true, true
	}
	if f, ok := toFloat64(val); ok {
		k, iv, whole := formatFloatKey(f)
		return k, iv, whole, true
	}
	return "", 0, false, false
}

// exactIntegerValue is v as an int64 when it is an integer value (Go
// integer types within int64) or a whole float64 within int64's range.
func exactIntegerValue(v interface{}) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case uint64:
		if x <= math.MaxInt64 {
			return int64(x), true
		}
		return 0, false
	case uint32:
		return int64(x), true
	case float64:
		if x == math.Trunc(x) && x >= -(1<<63) && x < 1<<63 {
			return int64(x), true
		}
	}
	return 0, false
}

// numberLiteralPKKey builds the primary-key btree key for a numeric literal.
// Integer literals go through the Raw text so full int64 precision is kept:
// routing them through the float64 Value corrupts values above 2^53 and the
// row is stored under (and looked up by) a wrong key.
func numberLiteralPKKey(numLit *query.NumberLiteral) (string, int64, bool) {
	if numLit.Raw != "" && !strings.ContainsAny(numLit.Raw, ".eE") {
		if iv, err := strconv.ParseInt(numLit.Raw, 10, 64); err == nil {
			return formatKey(iv), iv, true
		}
	}
	return formatFloatKey(numLit.Value)
}

// compositeKeySep separates columns in a composite primary key. Parts are
// NUL-escaped before the join (see buildCompositePK): formatKeyComponent's
// string/X: branches embed the value verbatim, and values CAN contain NUL
// bytes (bound parameters, \0 escapes in literals) — an unescaped NUL would
// forge a part boundary and collide distinct tuples.
const compositeKeySep = "\x00"

// formatKeyComponent formats a single value as a key component. Must be
// consistent with formatKey for int types so single-column PKs keep their
// existing on-disk representation.
// numericPrimaryKeyValue is the value a numeric primary key column stores
// for v (the string '7' is 7 in an INTEGER column), so the row's key is
// the number's key. A string written to an INTEGER primary key was keyed
// as text ("S:7") while the row held 7: lookups by the key (WHERE id = 7
// or '7') missed the row, UPDATE and DELETE left it alone, and 7 and '7'
// could both be inserted. A value the column refuses is returned as is
// (the row's type check reports it).
func numericPrimaryKeyValue(col *ColumnDef, v interface{}) interface{} {
	if v == nil {
		return v
	}
	switch col.Type {
	case "INTEGER", "BOOLEAN":
		if n, err := coerceIntegerColumnValue(v); err == nil {
			return n
		}
	case "REAL":
		if f, err := coerceRealColumnValue(v); err == nil {
			return f
		}
	}
	return v
}

// textPrimaryKey is the key of a number written to a single text primary
// key column (CHAR/VARCHAR/TEXT): the row stores the number's text
// (numberAsColumnText), so the key is that text, as a string key; ok is
// false for other columns and non-numeric values, whose keys are built as
// before.
func (c *Catalog) textPrimaryKey(table *TableDef, pkColName string, expr query.Expression, args []interface{}) (string, bool) {
	ci := table.GetColumnIndex(pkColName)
	if ci < 0 || !columnStoresText(&table.Columns[ci]) {
		return "", false
	}
	switch expr.(type) {
	case *query.NumberLiteral, *query.PlaceholderExpr, *query.UnaryExpr, *query.BooleanLiteral:
	default:
		return "", false
	}
	val, err := evaluateExpression(c, nil, nil, expr, args)
	if err != nil || val == nil {
		return "", false
	}
	val = hexForColumn(expr, &table.Columns[ci], val)
	if b, isBool := val.(bool); isBool {
		val = boolInt(b)
	}
	text, isText := numberAsColumnText(val).(string)
	if !isText {
		return "", false
	}
	if _, wasString := val.(string); wasString {
		return "", false
	}
	return "S:" + text, true
}

func formatKeyComponent(val interface{}) (string, bool) {
	switch v := val.(type) {
	case int:
		return formatKey(int64(v)), true
	case int64:
		return formatKey(v), true
	case float64:
		// Delegate to formatFloatKey so fractional floats stay distinct
		// ("F:"-tagged) instead of truncating to the same integer key —
		// mirroring the single-column PK fix in formatFloatKey. Whole floats
		// keep the legacy formatKey form, so existing on-disk keys are stable.
		k, _, _ := formatFloatKey(v)
		return k, true
	case string:
		return "S:" + v, true
	case bool:
		if v {
			return "B:1", true
		}
		return "B:0", true
	case nil:
		return "", false
	default:
		return "X:" + ValueToStringKey(v), true
	}
}

// buildCompositePK builds the btree key for a row given the table's PK columns
// and the already-evaluated rowValues slice (aligned with table.Columns). For
// single-column PKs this produces the same key as the legacy formatKey path,
// preserving backward compatibility. Returns ok=false if any PK column value
// is nil (PK implies NOT NULL).
func buildCompositePK(table *TableDef, rowValues []interface{}) (string, bool) {
	if len(table.PrimaryKey) == 0 {
		return "", false
	}
	parts := make([]string, 0, len(table.PrimaryKey))
	for _, pkCol := range table.PrimaryKey {
		idx := table.GetColumnIndex(pkCol)
		if idx < 0 || idx >= len(rowValues) {
			return "", false
		}
		part, ok := formatKeyComponent(rowValues[idx])
		if !ok {
			return "", false
		}
		parts = append(parts, part)
	}
	if len(parts) == 1 {
		return parts[0], true
	}
	// Multi-column keys join parts with NUL, so a NUL inside a part would
	// forge a part boundary: ("p\0S:q","r") and ("p","q\0S:r") both joined
	// to "S:p\0S:q\x00S:r", falsely rejecting the second tuple as a
	// duplicate PK and making REPLACE evict the other row. Escape parts with
	// the same injective scheme typeTaggedKey uses (identity on NUL-free
	// parts, so persisted NUL-free keys are unchanged); single-column keys
	// carry no separator and are returned above byte-identical.
	for i := range parts {
		parts[i] = escapeNULs(parts[i])
	}
	return strings.Join(parts, compositeKeySep), true
}

type proposedRowKey struct{}

type proposedRow struct {
	table  string
	values *[]interface{}
}

// WithProposedRow captures a single INSERT candidate for ON CONFLICT.
// Unlike the REPLACE hook, EXCLUDED needs generated columns and converted
// values, including when validation itself finds the duplicate.
func WithProposedRow(ctx context.Context, table string, values *[]interface{}) context.Context {
	return context.WithValue(ctx, proposedRowKey{}, proposedRow{table: table, values: values})
}

func captureProposedRow(ctx context.Context, table string, values []interface{}) {
	if ctx == nil {
		return
	}
	p, _ := ctx.Value(proposedRowKey{}).(proposedRow)
	if p.values != nil && *p.values == nil && strings.EqualFold(p.table, table) {
		// The transaction reuses the insertion buffer for subsequent writes.
		*p.values = slices.Clone(values)
	}
}

func (c *Catalog) Insert(ctx context.Context, stmt *query.InsertStmt, args []interface{}) (int64, int64, error) {
	return retryAfterDDL(func() (int64, int64, error) { return c.insertOnce(ctx, stmt, args) })
}

func (c *Catalog) insertOnce(ctx context.Context, stmt *query.InsertStmt, args []interface{}) (int64, int64, error) {
	defer c.bindSubqueryCache()()
	nested := ctx != nil && ctx.Value(stmtLockKey{}) != nil
	// A UNIQUE constraint is enforced by a check-then-insert, and the whole
	// statement runs under only c.mu.RLock(). Without serialization two
	// concurrent autocommit inserts of the same value both observe "no
	// duplicate" and both land, violating the constraint. (A duplicate PRIMARY
	// KEY is caught anyway because the B-tree is keyed on it; secondary UNIQUE
	// columns are not.) Explicit transactions rely on commit-time validation.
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
		// Don't return ErrTableNotFound here — insertLocked may need to check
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
	// Schema may have changed while we were lock-free; re-resolve if stale.
	if table != nil && c.schemaVersion.Load() != ver {
		var err error
		table, err = c.getTableLocked(stmt.Table)
		if err != nil && err != ErrTableNotFound {
			c.mu.RUnlock()
			return 0, 0, err
		}
	}

	// Check INSTEAD OF trigger first (needs lock).
	if trig := c.findInsteadOfTrigger(stmt.Table, "INSERT"); trig != nil {
		c.mu.RUnlock()
		return c.executeInsteadOfTrigger(ctx, trig, stmt, args)
	}

	if err := validateReturningColumns(table, stmt.Returning); err != nil {
		c.mu.RUnlock()
		return 0, 0, err
	}
	if table != nil && doNothing(stmt) && len(stmt.OnConflict.Columns) > 0 {
		target := stmt.OnConflict.Columns
		if !slices.ContainsFunc(c.replaceKeySetsLocked(table), func(key replaceKeySet) bool {
			return matchesConflictKey(target, key.cols)
		}) {
			c.mu.RUnlock()
			return 0, 0, fmt.Errorf("ON CONFLICT target (%s) does not match a primary or unique key", strings.Join(target, ", "))
		}
	}

	// REPLACE in a transaction becomes buffered DELETE + INSERT so its effect
	// stays invisible until COMMIT (see catalog_replace.go).
	if table != nil && canBufferReplace(stmt) && c.isBufferedMode() {
		keySets := c.replaceKeySetsLocked(table)
		reservation := newAutoIncrementReservation(stmt, table)
		replaceStmt := stmt
		if stmt.Select != nil {
			// Evaluate the SELECT once, up front, and replace its rows like a
			// VALUES list.
			numCols := len(stmt.Columns)
			if numCols == 0 {
				numCols = len(table.Columns)
			}
			rows, err := c.convertSelectToValueRows(stmt, numCols, args)
			if err != nil {
				c.mu.RUnlock()
				return 0, 0, err
			}
			valuesStmt := *stmt
			valuesStmt.Select = nil
			valuesStmt.Values = rows
			replaceStmt = &valuesStmt
		}
		afterTriggers := c.hasBeforeTriggerLocked(table.Name, "INSERT")
		c.mu.RUnlock()
		return c.insertReplaceBuffered(ctx, replaceStmt, args, table, keySets, reservation, afterTriggers)
	}

	// Determine buffered mode.  We can check enableBufferedWrites without the
	// lock because it is set once at engine open and never changed afterwards.
	useBuffer := c.isBufferedMode() && table != nil && stmt.ConflictAction != query.ConflictReplace
	if useBuffer {
		// Snapshot all metadata needed for the buffered row loop, then release
		// Catalog.mu so concurrent writers and DDL do not block us.
		snap, err := c.buildInsertSnapshot(table, stmt, args)
		if err != nil {
			c.mu.RUnlock()
			return 0, 0, err
		}
		c.mu.RUnlock()
		return c.insertBufferedLocked(ctx, stmt, args, snap)
	}

	// Direct mutation path (legacy single-writer or REPLACE).  Keep the lock.
	defer c.mu.RUnlock()
	if stmt.ConflictAction == query.ConflictReplace {
		evicted := c.countReplaceEvictions()
		id, n, err := c.insertLocked(ctx, stmt, args, table)
		return id, n + evicted(), err
	}
	return c.insertLocked(ctx, stmt, args, table)
}

// buildInsertRow maps provided value expressions to their target columns and
// fills unset columns with defaults (auto-increment, DEFAULT expression, or NULL).
// resolvePKConflict handles an existing primary key during INSERT by checking
// if the existing row is soft-deleted and applying the statement conflict action
// (IGNORE or REPLACE). Returns (true, nil) to skip the row, (false, nil) to
// proceed with insert, or (false, error) on failure.
func (c *Catalog) resolvePKConflict(tree btree.TreeStore, table *TableDef, stmt *query.InsertStmt, key string, partitionTrees ...tableTreeSnapshot) (bool, error) {
	// PRIMARY KEY uniqueness is table-wide, including partitioned tables.
	// Pending writes are keyed by partition tree name, so check every partition
	// rather than only the logical table name.
	if table.Partition != nil {
		if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
			pending := ts.getPendingWriteMap()
			for _, treeName := range table.getPartitionTreeNames() {
				pw, exists := pending[treeName].get(key)
				if !exists {
					continue
				}
				if vrow, decErr := decodeVersionedRow(pw.Value, len(table.Columns)); decErr == nil && vrow.Version.DeletedAt > 0 {
					continue
				}
				if ignoresDuplicate(stmt, table.PrimaryKey) {
					noteWarning(duplicatePrimaryKeyError(table.Name, key))
					return true, nil
				}
				return false, duplicatePrimaryKeyError(table.Name, key)
			}
		}
	}

	// Read-your-writes: a pending write in this txn supersedes the committed tree.
	// If the key was deleted earlier in this same txn, its PK is free for re-insert
	// even though the committed tree still holds the (not-yet-applied) live row.
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if m, ok := ts.getPendingWriteMap()[stmt.Table]; ok {
			if pw, exists := m.get(key); exists {
				if vrow, decErr := decodeVersionedRow(pw.Value, len(table.Columns)); decErr == nil && vrow.Version.DeletedAt > 0 {
					return false, nil // pending-deleted in this txn -> PK is free
				}
				// A pending live row is a genuine in-txn duplicate; it is rejected by
				// the keyInPendingWrites guard at the call site.
			}
		}
	}

	conflictTree := tree
	var existingData []byte
	if table.Partition == nil {
		var err error
		if bt, ok := tree.(*btree.BTree); ok {
			existingData, err = bt.GetString(key)
		} else {
			existingData, err = tree.Get([]byte(key))
		}
		if err != nil {
			return false, nil // Key does not exist, proceed with insert
		}
	} else {
		if len(partitionTrees) == 0 {
			for _, treeName := range table.getPartitionTreeNames() {
				if candidate, exists := c.tableTrees[treeName]; exists {
					partitionTrees = append(partitionTrees, tableTreeSnapshot{name: treeName, tree: candidate})
				}
			}
		}
		var pending map[string]*pendingTreeWrites
		if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
			pending = ts.getPendingWriteMap()
		}
		for _, partitionTree := range partitionTrees {
			candidate := partitionTree.tree
			if candidate == nil {
				continue
			}
			if pw, exists := pending[partitionTree.name].get(key); exists {
				// The transaction wrote the key in this partition: a
				// delete frees it (REPLACE's DELETE of its holder), a
				// live write was refused above.
				if vrow, decErr := decodeVersionedRow(pw.Value, len(table.Columns)); decErr == nil && vrow.Version.DeletedAt > 0 {
					continue
				}
			}
			var data []byte
			var err error
			if bt, ok := candidate.(*btree.BTree); ok {
				data, err = bt.GetString(key)
			} else {
				data, err = candidate.Get([]byte(key))
			}
			if err != nil {
				continue
			}
			vrow, decErr := decodeVersionedRow(data, len(table.Columns))
			if decErr == nil && vrow.Version.DeletedAt > 0 {
				continue
			}
			existingData = data
			conflictTree = candidate
			break
		}
		if existingData == nil {
			return false, nil
		}
	}

	vrow, decErr := decodeVersionedRow(existingData, len(table.Columns))
	isDeleted := decErr == nil && vrow.Version.DeletedAt > 0
	if isDeleted {
		return false, nil // Soft-deleted row can be replaced
	}
	// This transaction saw the key absent (a DELETE or UPDATE by primary
	// key found no row) and a concurrent transaction has inserted it since:
	// that is a write conflict, retryable, as MySQL's gap locks make it a
	// deadlock (1213) rather than a duplicate key (1062).
	if ts := c.getCurrentTxn(); ts != nil && ts.txnActive {
		if seen, recorded := ts.readValues[txn.WriteKey{TreeName: stmt.Table, Key: key}]; recorded && !seen.present {
			return false, fmt.Errorf("%w: primary key %q was inserted by a concurrent transaction", txn.ErrConflict, key)
		}
	}

	if ignoresDuplicate(stmt, table.PrimaryKey) {
		noteWarning(duplicatePrimaryKeyError(table.Name, key))
		return true, nil // Skip this row
	} else if stmt.ConflictAction == query.ConflictReplace {
		var deletedIndexEntries []deletedIndexEntry
		oldRow, decErr := decodeRow(existingData, len(table.Columns))
		if decErr == nil {
			for idxName, idxTree := range c.indexTrees {
				idxDef := c.indexes[idxName]
				if idxDef.TableName == stmt.Table && len(idxDef.Columns) > 0 {
					deletedEntry, err := deleteIndexEntryForRowTracked(idxName, table, idxDef, idxTree, oldRow, []byte(key))
					if err != nil {
						if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
							return false, fmt.Errorf("failed to delete from index %s for REPLACE: %w; failed to restore deleted index entries: %v", idxName, err, restoreErr)
						}
						return false, fmt.Errorf("failed to delete from index %s for REPLACE: %w", idxName, err)
					}
					if deletedEntry != nil {
						deletedIndexEntries = append(deletedIndexEntries, *deletedEntry)
					}
				}
			}
		}
		if err := deleteRowKey(conflictTree, []byte(key)); err != nil {
			if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
				return false, fmt.Errorf("failed to delete row for REPLACE: %w; failed to restore deleted index entries: %v", err, restoreErr)
			}
			return false, fmt.Errorf("failed to delete row for REPLACE: %w", err)
		}
		c.noteReplaceEviction()
		// Record an undo entry so a transaction ROLLBACK restores the row this
		// REPLACE evicted (PK conflict) and its index entries. Without it the
		// evicted, previously committed row was permanently lost when the txn
		// aborted. Mirrors insertRowIndexes' REPLACE eviction undo.
		if ts := c.getCurrentTxn(); ts != nil && ts.txnActive {
			undoIdx := make([]indexUndoEntry, 0, len(deletedIndexEntries))
			for _, del := range deletedIndexEntries {
				undoIdx = append(undoIdx, indexUndoEntry{
					indexName: del.indexName,
					key:       del.key,
					oldValue:  del.value,
					wasAdded:  false,
				})
			}
			c.appendUndoEntry(undoEntry{
				action:       undoDelete,
				tableName:    stmt.Table,
				tableTree:    conflictTree,
				key:          append([]byte(nil), key...),
				oldValue:     append([]byte(nil), existingData...),
				indexChanges: undoIdx,
			})
		}
		return false, nil // Proceed with insert after cleanup
	}
	return false, duplicatePrimaryKeyError(table.Name, key)
}

// ErrNoDefaultValue reports a NOT NULL column without a default that an
// INSERT left out (MySQL 1364, "Field 'c' doesn't have a default value"),
// or, for an INSERT through a view (View), MySQL's 1423 naming the view.
type ErrNoDefaultValue struct{ Column, View string }

func (e *ErrNoDefaultValue) Error() string {
	if e.View != "" {
		return "Field of view '" + e.View + "' underlying table doesn't have a default value"
	}
	return "Field '" + e.Column + "' doesn't have a default value"
}

// releaseAutoIncrement gives back an AUTO_INCREMENT value taken for a row
// that failed before it was written, when no later value was taken: MySQL
// does not consume ids for rows refused by their column checks. A
// concurrent insert that took the next value keeps the gap.
// defaultPrimaryKeyKey is the table key of a row whose single-column
// primary key the INSERT left out but whose column has a DEFAULT (and no
// AUTO_INCREMENT): the key of the default the row holds. The key used to be
// a generated row number while the row held the default, so `INSERT INTO
// t () VALUES ()` with `a INT NOT NULL DEFAULT 0 PRIMARY KEY` stored a = 0
// under key 1, and a later row a = 1 was refused as a duplicate. The
// generated number is given back.
func (c *Catalog) defaultPrimaryKeyKey(table *TableDef, row []interface{}, hasPrimaryKey, compositePK bool, generated int64) (string, bool) {
	if compositePK || len(table.PrimaryKey) != 1 {
		return "", false
	}
	idx := table.GetColumnIndex(table.PrimaryKey[0])
	if idx < 0 || idx >= len(row) || row[idx] == nil {
		return "", false
	}
	col := &table.Columns[idx]
	if col.AutoIncrement {
		return "", false
	}
	// A key of another type than INTEGER that was generated (its value was
	// NULL or left out) is keyed by the value the row holds now (a
	// non-strict write's implicit default, '').
	// (generated is the AUTO_INCREMENT column's value when the key is not
	// that column: nothing to re-key, and it must not be given back.)
	nonIntegerGenerated := !rowidPrimaryKey(col) && generated > 0 && !nonKeyAutoIncrement(table)
	if !nonIntegerGenerated && (hasPrimaryKey || col.defaultExpr == nil) {
		return "", false
	}
	k, ok := buildCompositePK(table, row)
	if !ok {
		return "", false
	}
	c.releaseAutoIncrement(table, generated)
	return k, true
}

func (c *Catalog) releaseAutoIncrement(table *TableDef, v int64) bool {
	inc, _ := autoIncrementStep()
	return v > 0 && atomic.CompareAndSwapInt64(&table.AutoIncSeq, autoIncrementCounterAfter(v, inc), v-1)
}

// ignoredAutoIncrements counts the AUTO_INCREMENT values an INSERT IGNORE
// gave back for rows it skipped. MySQL reserves one value per row for the
// statement: a skipped row's value goes to the next row, and the values
// left over are used up when the statement ends (INSERT IGNORE of 'dup',
// 'new' gives 'new' the skipped row's id, and the next statement's id
// follows both).
//
// It also follows InnoDB's reservations (innodb_autoinc_lock_mode 2): a
// multi-row INSERT ... VALUES reserves one value per row when it
// generates its first one, so a statement that fails after that uses up
// the rest (INSERT ('ok', 10), ('toolong', 11), ('x', 12) after id 2
// leaves the next id at 6, not 4); INSERT/REPLACE ... SELECT, whose row
// count is unknown, reserves batches of 1, 2, 4, ... values (at most
// 65535), so two rows use up three ids even when the statement succeeds.
type ignoredAutoIncrements struct {
	table    *TableDef
	released int64
	rows     int64 // rows reserved at the first generated value (0: none)
	bulk     bool  // reserved in doubling batches (INSERT ... SELECT)
	first    int64 // the statement's first generated value
	count    int64 // values generated
	maxGen   int64 // the largest value generated
}

// newAutoIncrementReservation tracks an INSERT's AUTO_INCREMENT values;
// composite, non-key and keyless counters reserve nothing ahead.
func newAutoIncrementReservation(stmt *query.InsertStmt, table *TableDef) *ignoredAutoIncrements {
	g := &ignoredAutoIncrements{table: table}
	if len(table.PrimaryKey) != 1 || nonKeyAutoIncrement(table) {
		return g
	}
	for i := range table.Columns {
		if !table.Columns[i].AutoIncrement {
			continue
		}
		switch {
		case stmt.Select != nil || stmt.WithSelect != nil:
			g.bulk = true
		case len(stmt.Values) > 1:
			g.rows = int64(len(stmt.Values))
		}
		break
	}
	return g
}

// generated records a value the statement generated.
func (g *ignoredAutoIncrements) generated(v int64) {
	if v <= 0 {
		return
	}
	if g.first == 0 {
		g.first = v
	}
	g.count++
	if v > g.maxGen {
		g.maxGen = v
	}
}

// ungenerated takes back a value generated tells of: a BEFORE INSERT
// trigger gave the row its own key (autoIncrementAfterTriggers).
func (g *ignoredAutoIncrements) ungenerated(v int64) {
	if v <= 0 || g.count == 0 {
		return
	}
	g.count--
	if g.first == v {
		g.first = 0
	}
	if g.maxGen == v {
		g.maxGen = v - 1
	}
}

// singlePrimaryKeyValue is the value of a single-column primary key in
// row (nil without one).
func singlePrimaryKeyValue(table *TableDef, row []interface{}) interface{} {
	if len(table.PrimaryKey) != 1 {
		return nil
	}
	if i := table.GetColumnIndex(table.PrimaryKey[0]); i >= 0 && i < len(row) {
		return row[i]
	}
	return nil
}

// singlePrimaryKeyChanged reports a BEFORE INSERT trigger's change of a
// single-column primary key: the row is then keyed by its stored value
// (it was stored under the key computed before the trigger ran, where
// lookups by its key never found it).
func singlePrimaryKeyChanged(table *TableDef, row []interface{}, before interface{}) bool {
	if len(table.PrimaryKey) != 1 {
		return false
	}
	after := singlePrimaryKeyValue(table, row)
	return after != nil && (before == nil || compareValues(before, after) != 0)
}

// autoIncrementTriggerSlot is the position of the single AUTO_INCREMENT
// primary key column when its value in row is the generated one (else
// -1), which it sets to 0: MySQL generates the value after the BEFORE
// INSERT triggers ran, so they read NEW.id as 0.
func autoIncrementTriggerSlot(table *TableDef, row []interface{}, generated int64) int {
	if generated <= 0 || len(table.PrimaryKey) != 1 || nonKeyAutoIncrement(table) {
		return -1
	}
	i := table.GetColumnIndex(table.PrimaryKey[0])
	if i < 0 || i >= len(row) || !table.Columns[i].AutoIncrement {
		return -1
	}
	if n, ok := toInt64(row[i]); !ok || n != generated {
		return -1
	}
	row[i] = int64(0)
	return i
}

// autoIncrementAfterTriggers puts the generated value back in the slot
// autoIncrementTriggerSlot hid when the triggers left it 0 or NULL, and
// returns it; a value of the triggers' own is the row's key, as an
// explicit one: the generated value is given back, the key raises the
// counter, and 0 is returned (the statement generated nothing for it).
func (c *Catalog) autoIncrementAfterTriggers(table *TableDef, row []interface{}, slot int, generated int64, raise *explicitAutoRaise) int64 {
	if slot < 0 {
		return generated
	}
	if row[slot] == nil {
		row[slot] = generated
		return generated
	}
	n, ok := toInt64(row[slot])
	if !ok {
		if f, isFloat := row[slot].(float64); isFloat && f == math.Trunc(f) && math.Abs(f) < 1<<62 {
			n, ok = int64(f), true
		}
	}
	if ok && n == 0 {
		row[slot] = generated
		return generated
	}
	c.releaseAutoIncrement(table, generated)
	if ok && n > 0 {
		raise.raise(table, n)
	}
	return 0
}

// bulkReserved is how many values InnoDB's doubling batches reserve for n.
func bulkReserved(n int64) int64 {
	total, batch := int64(0), int64(1)
	for total < n {
		total += batch
		if batch = batch * 2; batch > 65535 {
			batch = 65535
		}
	}
	return total
}

// skip gives a skipped row's value back for the statement's next row.
func (g *ignoredAutoIncrements) skip(c *Catalog, v int64) {
	if c.releaseAutoIncrement(g.table, v) {
		g.released++
	}
}

// finish uses up the values given back and not taken again, and the
// values a failed statement reserved (err is the statement's error).
func (g *ignoredAutoIncrements) finish(err error) {
	if g.table.Partition != nil {
		// A partitioned table gives unused values back at the statement's
		// end (ha_partition::release_auto_increment).
		return
	}
	inc, _ := autoIncrementStep()
	if g.released > 0 && !g.bulk {
		atomic.AddInt64(&g.table.AutoIncSeq, g.released*inc)
	}
	var reserved int64
	switch {
	case g.first == 0:
		return
	case g.bulk:
		// The batches cover the values the rows used: a skipped row's
		// value went to the next row (InnoDB's restore_auto_increment),
		// so INSERT IGNORE ... SELECT of two duplicates and three new
		// rows reserves three values, not seven.
		used := g.count
		if g.maxGen >= g.first {
			used = (g.maxGen-g.first)/inc + 1 // values of the series, not their span
		}
		reserved = bulkReserved(used)
	case err != nil && g.rows > 1:
		reserved = g.rows
	default:
		return
	}
	last := g.first + reserved*inc - 1 // the counter after the last reserved value
	for {
		cur := atomic.LoadInt64(&g.table.AutoIncSeq)
		if cur < g.first && !g.bulk || cur >= last {
			// The first value was given back: nothing was reserved (a
			// bulk insert's batch stays used even then).
			return
		}
		if atomic.CompareAndSwapInt64(&g.table.AutoIncSeq, cur, last) {
			return
		}
	}
}

// explicitAutoRaise is the AUTO_INCREMENT counter raise an explicit key
// value of the row being inserted made. InnoDB raises the counter only
// for a row it stores: a row INSERT IGNORE skips, ON DUPLICATE KEY UPDATE
// turns into an update, or a CHECK, foreign key or other unique key
// refuses gives the raise back (undo), while a stored row keeps it (keep).
// INSERT (7, dup) of a UNIQUE value made the next generated id 8, not 3.
type explicitAutoRaise struct {
	table    *TableDef
	from, to int64
}

// raise lifts table's counter to v when it is below v.
func (r *explicitAutoRaise) raise(table *TableDef, v int64) {
	v = autoIncrementRaiseTarget(v)
	for {
		cur := atomic.LoadInt64(&table.AutoIncSeq)
		if v <= cur {
			return
		}
		if atomic.CompareAndSwapInt64(&table.AutoIncSeq, cur, v) {
			if r != nil {
				if r.to == 0 {
					r.table, r.from = table, cur
				}
				r.to = v
			}
			return
		}
	}
}

// undo gives the current row's raise back unless the counter moved since.
func (r *explicitAutoRaise) undo() {
	if r != nil && r.to != 0 {
		atomic.CompareAndSwapInt64(&r.table.AutoIncSeq, r.to, r.from)
		r.to = 0
	}
}

// keep keeps the raise of a stored row.
func (r *explicitAutoRaise) keep() {
	if r != nil {
		r.to = 0
	}
}

// releaseAutoIncrementOnCheck is releaseAutoIncrement for a row refused by
// its column checks (NOT NULL, types, sizes, CHECK). Duplicate keys and
// foreign key violations keep the value, as InnoDB consumes it when the
// write itself fails.
func (c *Catalog) releaseAutoIncrementOnCheck(table *TableDef, v int64, err error) {
	if !refusedBeforeWrite(err) {
		return
	}
	c.releaseAutoIncrement(table, v)
}

// refusedBeforeWrite reports a row error MySQL raises while it fills the
// row, before the handler allocates an AUTO_INCREMENT value: anything but
// a duplicate key or a foreign key violation.
func refusedBeforeWrite(err error) bool {
	var dup *DuplicateKeyError
	var fk *ForeignKeyError
	return err != nil && !errors.As(err, &dup) && !errors.As(err, &fk)
}

func (c *Catalog) buildInsertRow(table *TableDef, insertColIndices []int, insertColumns []string, valueRow []query.Expression, args []interface{}, autoIncValue int64, rowValues []interface{}, checkDefaults bool) error {
	// rowValues may be the transaction's reused scratch buffer (ts.rowBuf):
	// a column that gets neither a value nor a default below must be NULL,
	// not whatever the previous INSERT of the transaction left in that slot
	// (INSERT INTO a (...) then INSERT INTO b (id, x) stored a's values in
	// b's omitted columns).
	for i := range rowValues {
		rowValues[i] = nil
	}
	// A column is "supplied" when the overlay below will write an explicit
	// value into it (a DEFAULT keyword in the value list requests the column
	// default, so it does not count as supplied). Supplied columns skip
	// default evaluation entirely: the overlay overwrites the slot, so an
	// un-evaluatable default must not fail an insert that never needs it.
	supplied := make([]bool, len(table.Columns))
	if insertColIndices != nil {
		for colIdx, tableColIdx := range insertColIndices {
			if colIdx < len(valueRow) && tableColIdx >= 0 && tableColIdx < len(supplied) {
				if _, isDefault := valueRow[colIdx].(*query.DefaultExpr); !isDefault {
					supplied[tableColIdx] = true
				}
			}
		}
	} else {
		for colIdx := 0; colIdx < len(valueRow) && colIdx < len(table.Columns); colIdx++ {
			if _, isDefault := valueRow[colIdx].(*query.DefaultExpr); !isDefault {
				supplied[colIdx] = true
			}
		}
	}

	for i := range supplied {
		if supplied[i] && table.Columns[i].generatedExpr != nil {
			return errGeneratedColumnValue(table.Columns[i].Name, table.Name)
		}
	}

	// A NOT NULL column without a default that the INSERT leaves out is
	// MySQL's 1364, not the 1048 an explicit NULL gets. With INSERT
	// triggers the check is left to row validation: SET NEW.col may give
	// the column its value. A single-column primary key is left out too:
	// an omitted INTEGER PRIMARY KEY gets a generated key, as in SQLite.
	// A column of a composite primary key is not: MySQL refuses it (1364)
	// or, non-strict, stores the implicit default (osTicket's installer
	// leaves out ost_file_chunk.chunk_id under sql_mode='').
	var omittedNoDefault []int // non-strict: these get implicit defaults
	if checkDefaults {
		for i, col := range table.Columns {
			if !supplied[i] && (col.NotNull || col.PrimaryKey || col.NoDefault) && !col.AutoIncrement && (!col.PrimaryKey || len(table.PrimaryKey) > 1 || !rowidPrimaryKey(&table.Columns[i])) && col.defaultExpr == nil && col.generatedExpr == nil {
				if _, ok := EnumImplicitDefault(&table.Columns[i]); ok {
					// A NOT NULL ENUM defaults to its first member, as in
					// MySQL (strict mode too): no 1364.
					omittedNoDefault = append(omittedNoDefault, i)
					continue
				}
				if lenient, _ := lenientWrite(); !lenient {
					return &ErrNoDefaultValue{Column: col.Name, View: insertView()}
				}
				// Non-strict: the implicit default (NULL for a nullable
				// column whose default was dropped), with MySQL's 1364
				// warning (none was recorded).
				noteWarning(&ErrNoDefaultValue{Column: col.Name, View: insertView()})
				if col.NotNull || col.PrimaryKey {
					omittedNoDefault = append(omittedNoDefault, i)
				}
			}
		}
	}

	// Set defaults for all columns first.
	for i, col := range table.Columns {
		if col.AutoIncrement {
			rowValues[i] = autoIncrementCell(&col, autoIncValue)
		} else if col.defaultExpr != nil && !supplied[i] {
			if defaultReadsColumns(table, col.defaultExpr) {
				continue // evaluated over the row below
			}
			defVal, err := EvalExpression(col.defaultExpr, args)
			if err != nil {
				// Value-materialization errors must fail the statement:
				// silently nil-filling stores NULL where the declared default
				// cannot be computed (the swallow class fixed for the INSTEAD
				// OF sites and the ALTER TABLE ADD COLUMN backfill).
				return fmt.Errorf("failed to evaluate value for column '%s': %w", col.Name, err)
			}
			rowValues[i] = hexForColumn(col.defaultExpr, &table.Columns[i], defVal)
		}
	}
	for _, i := range omittedNoDefault {
		rowValues[i] = lenientImplicitDefault(&table.Columns[i])
	}
	if !checkDefaults {
		// With INSERT triggers the omitted-column check is left to row
		// validation; a NOT NULL ENUM still starts at its first member.
		for i := range table.Columns {
			col := &table.Columns[i]
			if !supplied[i] && rowValues[i] == nil && col.defaultExpr == nil && col.generatedExpr == nil {
				if first, ok := EnumImplicitDefault(col); ok {
					rowValues[i] = first
				}
			}
		}
	}

	// Overlay explicit insert values.
	if insertColIndices != nil {
		for colIdx, tableColIdx := range insertColIndices {
			if colIdx < len(valueRow) && tableColIdx >= 0 {
				// The DEFAULT keyword leaves the column default (already set above).
				if _, isDefault := valueRow[colIdx].(*query.DefaultExpr); isDefault {
					continue
				}
				val, err := c.evaluateInsertValue(valueRow[colIdx], args, table, rowValues)
				if err == nil && autoIncValue > 0 && table.Columns[tableColIdx].AutoIncrement && c.autoIncrementPlaceholder(val) {
					continue // keeps the generated value
				}
				if err != nil {
					colName := ""
					if insertColumns != nil {
						colName = insertColumns[colIdx]
					} else if colIdx < len(table.Columns) {
						colName = table.Columns[colIdx].Name
					}
					return fmt.Errorf("failed to evaluate value for column '%s': %w", colName, err)
				}
				val = c.doubleToIntegerColumn(valueRow[colIdx], &table.Columns[tableColIdx], val, table.Columns, rowValues, args)
				valCtx := NewEvalContext(c, rowValues, table.Columns, args)
				val = c.temporalToNumberColumn(valueRow[colIdx], &table.Columns[tableColIdx], val, valCtx)
				val = c.decimalTextColumn(valueRow[colIdx], &table.Columns[tableColIdx], val, valCtx)
				rowValues[tableColIdx] = hexForColumn(valueRow[colIdx], &table.Columns[tableColIdx], val)
			}
		}
	} else {
		// Identity mapping: valueRow[i] maps to table.Columns[i].
		for colIdx := 0; colIdx < len(valueRow) && colIdx < len(table.Columns); colIdx++ {
			// The DEFAULT keyword leaves the column default (already set above).
			if _, isDefault := valueRow[colIdx].(*query.DefaultExpr); isDefault {
				continue
			}
			val, err := c.evaluateInsertValue(valueRow[colIdx], args, table, rowValues)
			if err != nil {
				return fmt.Errorf("failed to evaluate value for column '%s': %w", table.Columns[colIdx].Name, err)
			}
			if autoIncValue > 0 && table.Columns[colIdx].AutoIncrement && c.autoIncrementPlaceholder(val) {
				continue // keeps the generated value
			}
			val = c.doubleToIntegerColumn(valueRow[colIdx], &table.Columns[colIdx], val, table.Columns, rowValues, args)
			valCtx := NewEvalContext(c, rowValues, table.Columns, args)
			val = c.temporalToNumberColumn(valueRow[colIdx], &table.Columns[colIdx], val, valCtx)
			val = c.decimalTextColumn(valueRow[colIdx], &table.Columns[colIdx], val, valCtx)
			rowValues[colIdx] = hexForColumn(valueRow[colIdx], &table.Columns[colIdx], val)
		}
	}

	// An expression default naming other columns (DEFAULT (b + 1)) reads
	// the row's values, as in MySQL, in column order; it read the names as
	// strings.
	for i, col := range table.Columns {
		if col.AutoIncrement || col.defaultExpr == nil || supplied[i] || !defaultReadsColumns(table, col.defaultExpr) {
			continue
		}
		defVal, err := evaluateExpression(c, rowValues, table.Columns, col.defaultExpr, args)
		if err != nil {
			return fmt.Errorf("failed to evaluate value for column '%s': %w", col.Name, err)
		}
		rowValues[i] = hexForColumn(col.defaultExpr, &table.Columns[i], defVal)
	}

	// Ensure primary key is set: an integer one takes the generated
	// value (an omitted INTEGER PRIMARY KEY, as in SQLite). Another type
	// stays NULL, which row validation refuses (1048) or, non-strict,
	// turns into the type's implicit default: a VARCHAR key given NULL or
	// left out was stored as the generated number ('1', '2', ...).
	for i, col := range table.Columns {
		if col.PrimaryKey && rowValues[i] == nil && autoIncValue > 0 && (rowidPrimaryKey(&table.Columns[i]) || col.AutoIncrement) {
			rowValues[i] = autoIncrementCell(&table.Columns[i], autoIncValue)
		}
	}

	return nil
}

// validateInsertRow checks NOT NULL, composite PK, UNIQUE, CHECK, and FK constraints.
// Returns the (possibly updated) key, whether to skip the row, and any error.
func (c *Catalog) validateInsertRow(table *TableDef, tree btree.TreeStore, stmt *query.InsertStmt, rowValues []interface{}, args []interface{}, compositePK bool, key string, ts *catalogTxnState) (string, bool, error) {
	if err := c.computeGeneratedColumns(table, rowValues); err != nil {
		return key, false, err
	}
	// Check NOT NULL constraints
	for i, col := range table.Columns {
		if col.NotNull && !col.AutoIncrement && rowValues[i] == nil && !insertNullToImplicitDefault(table, rowValues, i) {
			return key, false, fmt.Errorf("NOT NULL constraint failed: column '%s' cannot be null", col.Name)
		}
	}
	if err := enforceColumnTypes(table, rowValues); err != nil {
		return key, false, c.firstAssignmentError(table, insertColumnList(stmt), rowValues, nil, args, err)
	}

	// For composite primary keys, build the btree key from all PK column values
	if compositePK {
		compositeKey, ok := buildCompositePK(table, rowValues)
		if !ok {
			return key, false, fmt.Errorf("composite PRIMARY KEY columns must all be non-null")
		}
		key = compositeKey
	}

	// Check constraints using the consolidated helper
	if err, skip := c.checkConstraintsForInsert(table, tree, stmt, rowValues, ts); err != nil {
		return key, false, err
	} else if skip {
		return key, true, nil
	}

	return key, false, nil
}

// checkConstraintsForInsert validates UNIQUE, CHECK, and FK constraints for INSERT.
// Uses the lock-based catalog access (table/index lookups require cat.mu).
// Returns (nil, true) when a UNIQUE conflict should cause the row to be skipped.
func (c *Catalog) checkConstraintsForInsert(table *TableDef, tree btree.TreeStore, stmt *query.InsertStmt, rowValues []interface{}, ts *catalogTxnState) (error, bool) {
	// Check UNIQUE constraints
	skipRow, err := c.checkUniqueConstraints(tree, table, stmt, rowValues, ts)
	if err != nil {
		return err, false
	}
	if skipRow {
		return nil, true // conflict: row should be skipped
	}

	// Check NOT NULL + CHECK + FOREIGN KEY via the shared row-validator.
	// The legacy (lock-based) path can use validateRowAgainstConstraints
	// directly because it holds c.mu; the snapshot path (validateInsertRow
	// in catalog_insert.go) cannot — it uses checkForeignKeyConstraintsSnapshot
	// with pre-captured FK refs.
	//
	// validateRowAgainstConstraints also covers NOT NULL, but
	// buildInsertRow + validateInsertRow already enforced NOT NULL before
	// this point, so the additional check is a no-op.
	if ignoresViolations(stmt) {
		// INSERT IGNORE skips a row failing CHECK or FOREIGN KEY.
		err := c.checkInsertConstraints(table, rowValues, nil)
		if err == nil {
			err = c.checkForeignKeyConstraints(table, rowValues, ts)
		}
		if err != nil {
			noteWarning(c.firstAssignmentError(table, insertColumnList(stmt), rowValues, nil, nil, err))
			return nil, true
		}
	}
	if err := c.validateRowAgainstConstraints(table, rowValues, nil); err != nil {
		return c.firstAssignmentError(table, insertColumnList(stmt), rowValues, nil, nil, err), false
	}

	if doNothing(stmt) && len(stmt.OnConflict.Columns) > 0 {
		for name, def := range c.indexes {
			if def.TableName == table.Name && c.conflictsWithTargetIndex(table, stmt.OnConflict.Columns, rowValues, ts, indexSnapshot{name: name, def: def, tree: c.indexTrees[name]}) {
				return nil, true
			}
		}
	}
	return nil, false
}

func (c *Catalog) insertLocked(ctx context.Context, stmt *query.InsertStmt, args []interface{}, tableArg ...*TableDef) (_, _ int64, retErr error) {
	// Check for INSTEAD OF INSERT trigger first (for views)
	if trig := c.findInsteadOfTrigger(stmt.Table, "INSERT"); trig != nil {
		return c.executeInsteadOfTrigger(ctx, trig, stmt, args)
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
		return 0, 0, fmt.Errorf("cannot insert into foreign table '%s'", stmt.Table)
	}

	// Get the target tree - may be partitioned
	tree, treeName, err := c.getInsertTargetTree(table, stmt, args)
	if err != nil {
		return 0, 0, err
	}

	// Determine column mapping.
	// When no columns are specified, all table columns are inserted in order.
	stmt = c.insertWithVisibleColumns(stmt, table)
	numInsertCols := len(stmt.Columns)
	if numInsertCols == 0 {
		numInsertCols = len(table.Columns)
	}

	// Pre-calculate insert column indices for performance.
	// Use a stack-allocated buffer for small tables to avoid a heap alloc.
	var insertColIndicesBuf [8]int
	var insertColIndices []int
	var insertColumns []string
	if len(stmt.Columns) > 0 {
		insertColumns = stmt.Columns
		n := len(stmt.Columns)
		if n <= 8 {
			insertColIndices = insertColIndicesBuf[:n]
		} else {
			insertColIndices = make([]int, n)
		}
		for i, colName := range stmt.Columns {
			if table.GetColumnIndex(colName) < 0 {
				return 0, 0, fmt.Errorf("Unknown column '%s' in 'field list'", colName) //nolint:staticcheck // MySQL's message (1054)
			}
			insertColIndices[i] = table.GetColumnIndex(colName)
		}
		if err := repeatedInsertColumn(stmt.Columns, insertColIndices); err != nil {
			return 0, 0, err
		}
	}

	// Insert each row
	rowsAffected := int64(0)

	// Handle INSERT...SELECT: execute SELECT and convert to value rows
	valueRows := insertValueSource{values: stmt.Values}
	if stmt.Select != nil {
		defer bindFieldCopies(table.Name, c.insertSelectFieldCopies(stmt))()
		var err error
		valueRows.sel, err = c.selectInsertRows(stmt, numInsertCols, args)
		if err != nil {
			return 0, 0, err
		}
	}

	// Cache transaction state to avoid repeated goroutine-shard lookups.
	ts := c.getCurrentTxn()
	txnActive := ts != nil && ts.txnActive

	// Save AutoIncSeq before the insert loop for statement rollback.
	savedAutoIncSeq := atomic.LoadInt64(&table.AutoIncSeq)

	var stmtInserts []stmtInsertEntry
	var insertedRows [][]interface{} // Track rows for trigger execution
	var insertErr error

	// Track pending-write and undo-log start positions for statement-level
	// rollback. The undo-log position is captured before any per-row undo
	// entries so the failure path can keep entries that
	// rollbackStatementInserts does not physically roll back (REPLACE
	// eviction undos, trigger-appended entries).
	pendingWriteStartPos := 0
	undoStartPos := 0
	if ts != nil {
		pendingWriteStartPos = ts.pendingLen()
		undoStartPos = len(ts.undoLog)
	}
	rollbackInsertErr := func(err error) (int64, int64, error) {
		// Discard buffered writes added by this statement.
		if ts != nil {
			ts.truncatePending(pendingWriteStartPos)
		}
		if rbErr := c.rollbackStatementInserts(tree, table, stmtInserts, savedAutoIncSeq); rbErr != nil {
			err = fmt.Errorf("%w; rollback failed: %v", err, rbErr)
		}
		if !txnActive {
			return 0, 0, err
		}
		// Inside explicit transaction - remove the undo entries
		// rollbackStatementInserts has already applied: each applied row's
		// undoInsert. A REPLACE row also appends an eviction
		// undoDelete (resolvePKConflict) whose restoration is NOT performed by
		// rollbackStatementInserts, and triggers may append their own entries —
		// those must survive so the eventual transaction ROLLBACK restores them.
		if ts != nil {
			inserted := make(map[string]bool, len(stmtInserts))
			for _, si := range stmtInserts {
				inserted[string(si.key)] = true
			}
			kept := ts.undoLog[:undoStartPos]
			for i := undoStartPos; i < len(ts.undoLog); i++ {
				e := ts.undoLog[i]
				if e.action == undoInsert && inserted[string(e.key)] {
					continue
				}
				kept = append(kept, e)
			}
			ts.undoLog = kept
		}
		return 0, 0, err
	}

	// Determine if we can use buffered writes for this insert.
	// Buffered mode defers B-tree mutation until commit. It supports tables
	// with secondary indexes as long as we are not doing REPLACE (which
	// requires immediate mutation of committed data).
	useBuffer := c.isBufferedMode() && stmt.ConflictAction != query.ConflictReplace
	// Skip allocating row copies when no triggers or RETURNING clause need them.
	needsInsertedRows := len(stmt.Returning) > 0 || len(c.getTriggersForTableLocked(stmt.Table, "INSERT")) > 0

	// The first AUTO_INCREMENT value the statement generated is its
	// LAST_INSERT_ID, as in MySQL (a multi-row INSERT used to report the
	// last one, so GORM and Sequelize gave rows the wrong ids).
	var firstAutoInc int64

	compositePK := len(table.PrimaryKey) > 1

	defer setWarningRow(0)
	records := claimInsertRecords(ctx, stmt)
	ignored := newAutoIncrementReservation(stmt, table)
	defer func() { ignored.finish(retErr) }()
	var raise explicitAutoRaise
	defer func() {
		if retErr != nil {
			raise.undo() // the failing row was not stored
		}
	}()
	for rowIdx := 0; rowIdx < valueRows.len(); rowIdx++ {
		valueRow := valueRows.row(rowIdx)
		setWarningColumns(stmt, table, stmt.Columns)
		setWarningRow(rowIdx + 1)
		if records != nil {
			records.N++
		}
		raise.keep() // the previous row was stored
		rowValues, key, autoIncValue, skipRow, rowErr := c.prepareInsertRow(
			ctx, table, stmt, args, valueRow, numInsertCols,
			insertColIndices, insertColumns, compositePK, ts, tree, &raise,
		)
		if !refusedBeforeWrite(rowErr) {
			ignored.generated(autoIncValue) // a row refused while filled allocates none
		}
		if rowErr != nil {
			insertErr = rowErr
			break
		}
		if skipRow {
			// INSERT IGNORE gives an ignored row's AUTO_INCREMENT value
			// back, as MySQL restores it (restore_auto_increment).
			ignored.skip(c, autoIncValue)
			raise.undo()
			continue
		}
		// Each row goes to its own partition (see the buffered path).
		rowTree, rowTreeName := tree, treeName
		if table.Partition != nil {
			// prepareInsertRow routed the row already (skipping it under
			// IGNORE when no partition takes it).
			if rowTree, rowTreeName, rowErr = c.partitionTreeForRow(table, rowValues); rowErr != nil {
				insertErr = rowErr
				break
			}
			if rowErr = checkInsertPartitions(table, stmt, rowTreeName); rowErr != nil {
				insertErr = rowErr
				break
			}
		}

		// Encode row with temporal versioning.
		// Reuse the per-transaction buffer to avoid a heap alloc per row.
		var valueData []byte
		if ts != nil {
			var err error
			valueData, err = ts.encodeRowInArena(rowValues, time.Now().Unix())
			if err != nil {
				insertErr = err
				break
			}
		} else {
			var err error
			valueData, err = encodeVersionedRow(rowValues, nil)
			if err != nil {
				insertErr = err
				break
			}
		}

		if useBuffer {
			// Buffered write path: defer B-tree mutation to commit time.
			// Skip WAL — txn.Manager handles durability at commit.
			bufferedRow, skipRow, bufferedErr := c.applyInsertRowBuffered(
				stmt, table, rowTree, rowTreeName, ts, rowValues, key, valueData, needsInsertedRows,
			)
			if bufferedErr != nil {
				insertErr = bufferedErr
				break
			}
			if skipRow {
				continue
			}
			if bufferedRow != nil {
				insertedRows = append(insertedRows, bufferedRow)
			}
			if firstAutoInc == 0 {
				firstAutoInc = autoIncValue
			}
			noteExplicitInsertID(ctx, table, rowValues, autoIncValue)
			raiseUnsignedAutoIncrement(table, rowValues)
			rowsAffected++
			if trigErr := c.fireAfterInsertTriggers(ctx, stmt, table, bufferedRow); trigErr != nil {
				insertErr = trigErr
				break
			}
			continue
		}

		// Direct mutation path (legacy single-writer mode).
		insertedRow, stmtInsert, skipRow, directErr := c.applyInsertRowDirect(
			ctx, stmt, table, rowTree, rowTreeName, ts, txnActive, rowValues, key, valueData, needsInsertedRows,
		)
		if directErr != nil {
			insertErr = directErr
			break
		}
		if skipRow {
			ignored.skip(c, autoIncValue) // an ignored row
			raise.undo()
			continue
		}
		stmtInserts = append(stmtInserts, stmtInsert)
		if insertedRow != nil {
			insertedRows = append(insertedRows, insertedRow)
		}
		if firstAutoInc == 0 {
			firstAutoInc = autoIncValue
		}
		noteExplicitInsertID(ctx, table, rowValues, autoIncValue)
		raiseUnsignedAutoIncrement(table, rowValues)
		rowsAffected++
		if trigErr := c.fireAfterInsertTriggers(ctx, stmt, table, insertedRow); trigErr != nil {
			insertErr = trigErr
			break
		}
	}

	if insertErr == nil {
		// A strict statement's conversion error ('5z' + 0 in VALUES or
		// the SELECT of INSERT ... SELECT) fails it, rows undone.
		insertErr = StrictConversionError()
	}
	// Statement-level atomicity: undo all inserts on error
	if insertErr != nil {
		return rollbackInsertErr(insertErr)
	}

	// Finalize the INSERT: RETURNING → AFTER triggers → cache invalidation →
	// store RETURNING → vacuum bookkeeping. Any error here is reported
	// through the same rollback path so a RETURNING/trigger failure does
	// not leave the B-tree in a partially-applied state.
	if err := c.finalizeInsert(ctx, stmt, table, insertedRows, args, rowsAffected); err != nil {
		return rollbackInsertErr(err)
	}

	return reportedInsertID(table, firstAutoInc), rowsAffected, nil
}

// reportedInsertID is the insert id an INSERT reports: a keyless table's
// rows are keyed by a hidden row number, which is no AUTO_INCREMENT value
// (MySQL reports 0 and keeps LAST_INSERT_ID()); it was reported, so
// LAST_INSERT_ID() after a write to a log table lost the id of the row
// inserted before it.
func reportedInsertID(table *TableDef, id int64) int64 {
	if len(table.PrimaryKey) > 0 {
		return id
	}
	for i := range table.Columns {
		if table.Columns[i].AutoIncrement || table.Columns[i].PrimaryKey {
			return id
		}
	}
	return 0
}

// prepareInsertRow is the per-row pre-flight for insertLocked. It performs
// the validation, key generation, row build, RLS check, and constraint
// resolution steps, then returns the row, the resolved key, the auto-inc
// value (if generated), a skip flag, and any error. The caller is
// responsible for encoding the row and applying it (buffered or direct
// path). This extraction keeps insertLocked focused on the apply loop
// and gives prepareInsertRow a clear input/output contract that is
// independently testable.
//
// Returns:
//   - rowValues: the built row, suitable for encoding
//   - key:       the resolved B-tree key (after auto-inc if applicable)
//   - autoInc:   the auto-increment value generated for this row (0 if N/A)
//   - skipRow:   true if the row should be skipped (IGNORE/REPLACE behavior)
//   - err:       any validation/RLS/constraint error
func (c *Catalog) prepareInsertRow(
	ctx context.Context,
	table *TableDef,
	stmt *query.InsertStmt,
	args []interface{},
	valueRow []query.Expression,
	numInsertCols int,
	insertColIndices []int,
	insertColumns []string,
	compositePK bool,
	ts *catalogTxnState,
	tree btree.TreeStore,
	raise *explicitAutoRaise,
) (rowValues []interface{}, key string, autoIncValue int64, skipRow bool, err error) {
	valueRow = c.pinPrimaryKeyValue(table, insertColIndices, numInsertCols, valueRow, args)
	// Validate value count matches column count. Only DEFAULT VALUES may omit
	// values; a short value list without an explicit column list is rejected (as
	// MySQL does). The previous AUTO_INCREMENT relaxation positionally misaligned
	// the row (the value landed in the autoinc column, NULLing the real target).
	if len(valueRow) != numInsertCols {
		defaultValuesRow := len(valueRow) == 0 && len(stmt.Columns) == 0
		if !defaultValuesRow {
			return nil, "", 0, false, fmt.Errorf("INSERT has %d columns but %d values", numInsertCols, len(valueRow))
		}
	}

	// Generate unique key (use auto-increment if primary key exists).
	// For composite primary keys we defer key generation until after
	// rowValues have been evaluated (the composite key is built from
	// all PK column values together).
	hasPrimaryKey := false
	if !compositePK {
		for _, pkColName := range table.PrimaryKey {
			// Find which valueRow index corresponds to this PK column.
			valueIdx := -1
			if insertColIndices != nil {
				for i, tci := range insertColIndices {
					if tci >= 0 && strings.EqualFold(table.Columns[tci].Name, pkColName) {
						valueIdx = i
						break
					}
				}
			} else {
				for i := 0; i < numInsertCols && i < len(table.Columns); i++ {
					if strings.EqualFold(table.Columns[i].Name, pkColName) {
						valueIdx = i
						break
					}
				}
			}
			if valueIdx < 0 || valueIdx >= len(valueRow) {
				continue
			}
			hasPrimaryKey = true
			if c.generatesAutoIncrement(table, pkColName, valueRow[valueIdx], args) {
				continue // 0 or NULL: the next AUTO_INCREMENT value
			}
			if k, ok := c.textPrimaryKey(table, pkColName, valueRow[valueIdx], args); ok {
				key = k
			} else if numLit, ok := valueRow[valueIdx].(*query.NumberLiteral); ok {
				k, iv, whole := numberLiteralPKKey(numLit)
				key = k
				// Keep auto-inc counter ahead of explicit (integer) values.
				if whole && !nonKeyAutoIncrement(table) {
					raise.raise(table, iv)
				}
			} else {
				// Non-numeric primary key (TEXT, etc.)
				val, evErr := evaluateExpression(c, nil, nil, valueRow[valueIdx], args)
				if ci := table.GetColumnIndex(pkColName); ci >= 0 {
					val = hexForColumn(valueRow[valueIdx], &table.Columns[ci], val)
					val = numericPrimaryKeyValue(&table.Columns[ci], val)
				}
				if evErr == nil && val != nil {
					if strVal, ok := toString(val); ok {
						key = "S:" + strVal // Prefix to distinguish from numeric keys
					} else if k, iv, whole, ok := numericPKKey(val); ok {
						key = k
						if whole && !nonKeyAutoIncrement(table) {
							raise.raise(table, iv)
						}
					}
				}
			}
		}
	} else {
		hasPrimaryKey = true // composite PKs are always present
	}

	if !compositePK && (!hasPrimaryKey || key == "") {
		// Generate auto-increment key (per-table counter)
		generated, nextErr := nextAutoIncrement(table)
		if nextErr != nil {
			return nil, "", 0, false, nextErr
		}
		autoIncValue = cappedAutoIncrement(table, generated)
		key = formatKey(autoIncValue)
		if autoIncValue != generated && tree != nil {
			// The counter is past the type's range: a row holding the
			// largest value is a duplicate even for REPLACE, as in MySQL.
			if old, err := tree.Get([]byte(key)); err == nil && old != nil && storedRowIsLive(old, len(table.Columns)) {
				if ignoresDuplicate(stmt, table.PrimaryKey) {
					noteWarning(duplicatePrimaryKeyError(table.Name, key))
					return nil, "", 0, true, nil
				}
				return nil, "", 0, false, duplicatePrimaryKeyError(table.Name, key)
			}
		}
	} else if compositePK || nonKeyAutoIncrement(table) {
		autoIncValue = c.compositeAutoIncrement(table, insertColIndices, valueRow, args)
	}

	// Build full row with all columns.
	// Reuse the per-transaction scratch buffer when available to avoid a heap alloc.
	if n := len(table.Columns); n <= 8 && ts != nil {
		rowValues = ts.rowBuf[:n]
	} else {
		rowValues = make([]interface{}, n)
	}
	if buildErr := c.buildInsertRow(table, insertColIndices, insertColumns, valueRow, args, autoIncValue, rowValues, len(c.getTriggersForTableLocked(stmt.Table, "INSERT")) == 0); buildErr != nil {
		c.releaseAutoIncrement(table, autoIncValue)
		return nil, "", 0, false, buildErr
	}
	// BEFORE INSERT triggers run before the row is checked and encoded, as
	// in MySQL, so SET NEW.col changes what is validated and stored.
	triggerKeyed := false
	if len(c.getTriggersForTableLocked(stmt.Table, "INSERT")) > 0 {
		// A trigger body's own INSERT reuses ts.rowBuf.
		rowValues = append([]interface{}(nil), rowValues...)
		keyBefore := singlePrimaryKeyValue(table, rowValues)
		slot := autoIncrementTriggerSlot(table, rowValues, autoIncValue)
		if trigErr := c.executeTriggers(ctx, stmt.Table, "INSERT", "BEFORE", rowValues, nil, table.Columns); trigErr != nil {
			// The row was never written: InnoDB has not used its value.
			c.releaseAutoIncrement(table, autoIncValue)
			return nil, "", 0, false, fmt.Errorf("BEFORE INSERT trigger failed: %w", trigErr)
		}
		autoIncValue = c.autoIncrementAfterTriggers(table, rowValues, slot, autoIncValue, raise)
		triggerKeyed = singlePrimaryKeyChanged(table, rowValues, keyBefore)
		if repErr := replaceConflictsAfterTriggers(ctx, table.Name, rowValues); repErr != nil {
			raise.keep() // REPLACE met its conflict: InnoDB keeps the raise
			return nil, "", 0, false, repErr
		}
	}

	// Apply Row-Level Security check for INSERT
	if allowed, rlsErr := c.checkRowCheckLocked(ctx, stmt.Table, table.Columns, rowValues, security.PolicyInsert); rlsErr != nil {
		return nil, "", 0, false, fmt.Errorf("RLS policy check failed for INSERT: %w", rlsErr)
	} else if !allowed {
		return nil, "", 0, false, fmt.Errorf("RLS policy denied INSERT on table '%s'", stmt.Table)
	}

	// Validate row constraints and resolve key (in the row's own partition)
	if table.Partition != nil {
		var rowTreeName string
		if tree, rowTreeName, err = c.partitionTreeForRow(table, rowValues); err == nil {
			err = checkInsertPartitions(table, stmt, rowTreeName)
		}
		if err != nil {
			if ignoredPartitionMiss(stmt, err) {
				return rowValues, key, autoIncValue, true, nil
			}
			return nil, "", 0, false, err
		}
	}
	// A key a BEFORE INSERT trigger set is built from the stored row.
	key, skipRow, err = c.validateInsertRow(table, tree, stmt, rowValues, args, compositePK || triggerKeyed, key, ts)
	captureProposedRow(ctx, table.Name, rowValues)
	if err != nil {
		c.releaseAutoIncrementOnCheck(table, autoIncValue, err)
	} else if k, ok := c.defaultPrimaryKeyKey(table, rowValues, hasPrimaryKey, compositePK, autoIncValue); ok {
		key, autoIncValue = k, 0
	}
	return rowValues, key, autoIncValue, skipRow, err
}

// fireAfterInsertTriggers runs the AFTER INSERT triggers of one row right
// after it is inserted (insertLocked), as MySQL fires row triggers.
func (c *Catalog) fireAfterInsertTriggers(ctx context.Context, stmt *query.InsertStmt, table *TableDef, row []interface{}) error {
	if row == nil {
		return nil // no triggers (needsInsertedRows was false)
	}
	if err := c.executeTriggers(ctx, stmt.Table, "INSERT", "AFTER", row, nil, table.Columns); err != nil {
		return fmt.Errorf("AFTER INSERT trigger failed: %w", err)
	}
	return nil
}

// finalizeInsert runs the post-apply bookkeeping for a successful INSERT
// statement: evaluate RETURNING, invalidate the query cache, store the
// RETURNING rows, and update the AutoVacuum live tuple counter. AFTER
// INSERT triggers have already run, one row at a time in the insert loop
// (fireAfterInsertTriggers). Any error returned here is a statement-level
// error - the caller is expected to roll back the entire statement so a
// RETURNING failure does not leave the B-tree (or trigger side effects)
// in a partially applied state.
func (c *Catalog) finalizeInsert(
	ctx context.Context,
	stmt *query.InsertStmt,
	table *TableDef,
	insertedRows [][]interface{},
	args []interface{},
	rowsAffected int64,
) error {
	// RETURNING (a RETURNING error rolls the whole statement back,
	// trigger side effects included).
	var returningRows [][]interface{}
	var returningCols []string
	if len(stmt.Returning) > 0 && rowsAffected > 0 {
		for _, insertedRow := range insertedRows {
			returningRow, cols, err := c.evaluateReturning(stmt.Returning, insertedRow, table, args)
			if err != nil {
				return fmt.Errorf("RETURNING clause failed: %w", err)
			}
			returningRows = append(returningRows, returningRow)
			if returningCols == nil {
				returningCols = cols
			}
		}
	}

	// Invalidate query cache for the affected table
	c.invalidateQueryCache(stmt.Table)

	// Store returning rows for retrieval
	c.storeDMLReturning(ctx, table, stmt.Returning, returningRows, returningCols)

	// Track live tuples for AutoVacuum
	if rowsAffected > 0 {
		c.ensureVacuumMaps()
		c.vacuumMu.Lock()
		c.liveTuples[stmt.Table] += rowsAffected
		c.vacuumMu.Unlock()
	}

	return nil
}

// applyInsertRowBuffered buffers a single INSERT row for commit-time
// application. Returns:
//
//   - insertedRow: a defensive copy of rowValues if needsInsertedRows is
//     true and the row was actually buffered; nil otherwise (skipped,
//     conflict, or no caller wanted a copy).
//   - skipRow:     true if the caller should `continue` to the next row
//     (IGNORE/REPLACE skip, PK conflict, index-skip). The caller must
//     still pass a non-nil skipRow=true back up so finalizeInsert does
//     not see the row.
//   - err:         a statement-level error; the caller must `break` the
//     per-row loop and roll back.
//
// This is the per-row extraction of the buffered INSERT path that was
// previously inline in insertLocked. It defers all B-tree and index
// mutations to commit time; WAL is skipped because the txn.Manager
// handles durability at commit. The PK conflict and pending-write
// checks here use the post-prepare values (committed tree + buffered
// writes) so the row is consistent with the in-txn view.
func (c *Catalog) applyInsertRowBuffered(
	stmt *query.InsertStmt,
	table *TableDef,
	tree btree.TreeStore,
	treeName string,
	ts *catalogTxnState,
	rowValues []interface{},
	key string,
	valueData []byte,
	needsInsertedRows bool,
) (insertedRow []interface{}, skipRow bool, err error) {
	// Check PK conflict against committed data AND buffered writes.
	if skip, err := c.resolvePKConflict(tree, table, stmt, key); err != nil {
		return nil, false, err
	} else if skip {
		return nil, true, nil
	}
	if c.keyInPendingWrites(treeName, key, len(table.Columns)) {
		if ignoresDuplicate(stmt, table.PrimaryKey) {
			noteWarning(duplicatePrimaryKeyError(table.Name, key))
			return nil, true, nil
		}
		return nil, false, duplicatePrimaryKeyError(table.Name, key)
	}

	// Record the value we read (nil if absent, soft-deleted row if
	// deleted) so that commit-time validation detects any concurrent
	// change to this key.
	var existingValue []byte
	if bt, ok := tree.(*btree.BTree); ok {
		existingValue, _ = bt.GetString(key)
	} else {
		existingValue, _ = tree.Get([]byte(key))
	}
	readAbsent := existingValue == nil && ts.absentReadOnWrite(treeName, key, tree)
	if !readAbsent {
		c.recordManagerReadTs(ts, treeName, key, existingValue, tree)
	}

	// Build index updates for commit-time application.
	idxUpdates, skipRow, idxErr := c.buildBufferedInsertIndexes(table, stmt, key, rowValues, ts)
	if idxErr != nil {
		return nil, false, idxErr
	}
	if skipRow {
		return nil, true, nil
	}

	// Buffer the write for commit-time application.
	if err := c.appendPendingWriteTs(ts, PendingWrite{
		TreeName:     treeName,
		Key:          key,
		Value:        valueData,
		IndexUpdates: idxUpdates,
		readAbsent:   readAbsent,
	}); err != nil {
		return nil, false, err
	}

	if needsInsertedRows {
		rowCopy := make([]interface{}, len(rowValues))
		copy(rowCopy, rowValues)
		return rowCopy, false, nil
	}
	return nil, false, nil
}

// applyInsertRowDirect is the per-row extraction of the legacy single-writer
// INSERT path. Unlike the buffered path it commits the B-tree mutation
// immediately and records the WAL entry before applying the change. The
// helper encapsulates the full per-row contract — WAL append, PK conflict
// resolution, BEFORE trigger execution, B-tree store, secondary-index
// update with rollback-on-failure, vector index update, undo log entry,
// and statement-level tracking — so insertLocked is left as a thin loop
// that dispatches to either the buffered or direct apply path.
//
// The trickiest concern is the index-update-failure rollback: by the time
// insertRowIndexes reports failure, the row has already been Put into the
// B-tree. We must therefore (a) delete the row, and (b) walk back any
// index entries that were successfully added during the failed
// insertRowIndexes call. Both cleanups tolerate ErrKeyNotFound because
// either tree may have been touched multiple times during a single
// index-update cycle. Cleanup errors are wrapped into the original
// failure so the caller still sees the root cause.
//
// Returns:
//   - insertedRow: a defensive copy of rowValues when the caller needs it
//     for RETURNING or AFTER triggers; nil otherwise.
//   - stmtInsert:  the per-statement tracker entry the caller must append
//     to stmtInserts for statement-level rollback.
//   - skipRow:     true when the row was already taken by a conflicting
//     statement (IGNORE semantics) — caller should not count it.
//   - err:         any unrecoverable error. Caller breaks the loop and
//     rolls back the statement.
func (c *Catalog) applyInsertRowDirect(
	ctx context.Context,
	stmt *query.InsertStmt,
	table *TableDef,
	tree btree.TreeStore,
	treeName string, // the partition tree for a partitioned table
	ts *catalogTxnState,
	txnActive bool,
	rowValues []interface{},
	key string,
	valueData []byte,
	needsInsertedRows bool,
) (insertedRow []interface{}, stmtInsert stmtInsertEntry, skipRow bool, err error) {
	// Log to WAL before applying change (mirrors the buffered path's
	// skip-WAL rationale in reverse: here durability is per-statement,
	// so a crash mid-loop is recoverable from the WAL).
	if c.wal != nil && txnActive {
		walData, walErr := encodeLogicalWALData(treeName, []byte(key), valueData)
		if walErr != nil {
			return nil, stmtInsertEntry{}, false, walErr
		}
		record := &storage.WALRecord{
			TxnID: ts.txnID,
			Type:  storage.WALInsert,
			Data:  walData,
		}
		if appendErr := c.appendDirectWAL(ts, record); appendErr != nil {
			return nil, stmtInsertEntry{}, false, appendErr
		}
	}

	// Enforce PRIMARY KEY uniqueness - check if key already exists.
	if pkSkip, pkErr := c.resolvePKConflict(tree, table, stmt, key); pkErr != nil {
		return nil, stmtInsertEntry{}, false, pkErr
	} else if pkSkip {
		return nil, stmtInsertEntry{}, true, nil
	}

	// Store in B+Tree.
	var putErr error
	if bt, ok := tree.(*btree.BTree); ok {
		putErr = bt.PutString(key, valueData)
	} else {
		putErr = tree.Put([]byte(key), valueData)
	}
	if putErr != nil {
		return nil, stmtInsertEntry{}, false, fmt.Errorf("failed to store row: %w", putErr)
	}

	// Update indexes and track changes for undo.
	idxChanges, idxSkip, idxErr := c.insertRowIndexes(tree, table, stmt, key, rowValues, ts)
	if idxErr != nil {
		// Row was stored but index failed - delete the row and roll back
		// any index entries that were successfully inserted in this iteration.
		// Cleanup errors are wrapped into the original failure but do not
		// shadow it, preserving the root cause for diagnostics.
		if rbErr := deleteRowKey(tree, []byte(key)); rbErr != nil && !errors.Is(rbErr, btree.ErrKeyNotFound) {
			idxErr = fmt.Errorf("%w; row cleanup failed: %v", idxErr, rbErr)
		}
		for _, undo := range idxChanges {
			if !undo.wasAdded {
				continue
			}
			idxTree2, ok := c.indexTrees[undo.indexName]
			if !ok {
				continue
			}
			if rbErr := idxTree2.Delete(undo.key); rbErr != nil && !errors.Is(rbErr, btree.ErrKeyNotFound) {
				idxErr = fmt.Errorf("%w; index cleanup failed for %s: %v", idxErr, undo.indexName, rbErr)
			}
		}
		return nil, stmtInsertEntry{}, false, idxErr
	}
	if idxSkip {
		return nil, stmtInsertEntry{}, true, nil
	}

	// Update vector indexes.
	if vErr := c.updateVectorIndexesForInsert(stmt.Table, rowValues, key); vErr != nil {
		return nil, stmtInsertEntry{}, false, vErr
	}

	// Record undo log entry for rollback (after applying change).
	if txnActive {
		keyCopy := []byte(key)
		c.appendUndoEntry(undoEntry{
			action:       undoInsert,
			tableName:    stmt.Table,
			tableTree:    tree,
			key:          keyCopy,
			indexChanges: idxChanges,
		})
	}

	// Build the per-statement tracker entry. The caller appends this to
	// stmtInserts so rollbackStatementInserts can walk back the keys
	// added by this statement on error.
	si := stmtInsertEntry{key: []byte(key), tree: tree}
	for _, ic := range idxChanges {
		si.idxKeys = append(si.idxKeys, struct {
			idxName string
			key     []byte
		}{ic.indexName, ic.key})
	}

	var rowCopy []interface{}
	if needsInsertedRows {
		rowCopy = make([]interface{}, len(rowValues))
		copy(rowCopy, rowValues)
	}
	return rowCopy, si, false, nil
}

// selectInsertRows executes the SELECT part of INSERT...SELECT; its rows
// become the expression rows the insert loop processes (insertSelectRows).
func (c *Catalog) selectInsertRows(stmt *query.InsertStmt, numCols int, args []interface{}) (*insertSelectRows, error) {
	// The source is a whole statement: its rows come in a covering
	// index's order, as MySQL inserts them (catalog_covering_order.go).
	unmark := markWholeStatement(stmt.Select)
	unbind := BindOrderedPartitionReads()
	selectCols, selectRows, err := c.selectLocked(stmt.Select, args)
	unbind()
	unmark()
	if err != nil {
		return nil, fmt.Errorf("INSERT...SELECT failed: %w", err)
	}
	if len(selectCols) != numCols {
		return nil, insertSelectColumnCount(numCols, len(selectCols))
	}
	r := c.newInsertSelectRows(stmt, numCols, args)
	r.rows = selectRows
	return r, nil
}

func insertSelectColumnCount(insertCols, selectCols int) error {
	return fmt.Errorf("INSERT...SELECT column count mismatch: INSERT has %d columns, SELECT returns %d columns", insertCols, selectCols)
}

// newInsertSelectRows returns the conversions of an INSERT ... SELECT's
// rows to its target columns, without rows.
func (c *Catalog) newInsertSelectRows(stmt *query.InsertStmt, numCols int, args []interface{}) *insertSelectRows {
	// A JSON extraction selected into a text column is its JSON text, as
	// in MySQL (j->'$.k' of "v" stores '"v"'; arrays and objects their
	// JSON, not the Go form).
	r := &insertSelectRows{c: c, stmt: stmt}
	r.textFromJSON, r.jsonTargets = c.insertSelectJSONTextColumns(stmt, numCols)
	r.jsonExtracted = c.insertSelectJSONExtractions(stmt, numCols)
	r.doubles = c.insertSelectDoubleColumns(stmt, numCols, args)
	r.temporalTo, r.textTo, r.temporalCtx = c.insertSelectTemporalTargets(stmt, numCols, args)
	return r
}

// convertSelectToValueRows evaluates an INSERT ... SELECT's query and
// returns its rows as literal value rows.
func (c *Catalog) convertSelectToValueRows(stmt *query.InsertStmt, numCols int, args []interface{}) ([][]query.Expression, error) {
	r, err := c.selectInsertRows(stmt, numCols, args)
	if err != nil {
		return nil, err
	}
	valueRows := make([][]query.Expression, r.len())
	for i := range valueRows {
		valueRows[i] = r.row(i)
	}
	return valueRows, nil
}

// insertSelectRows is an INSERT ... SELECT's evaluated query, its rows
// converted to literal value rows one at a time as the INSERT reads them
// (row): converting them all first held every row twice, and a row read
// is dropped, so the query's rows shrink while the INSERT's writes grow.
type insertSelectRows struct {
	c            *Catalog
	stmt         *query.InsertStmt
	rows         [][]interface{}
	base         int // rows of the query before rows (a streamed batch)
	textFromJSON []query.Expression
	jsonTargets  []*ColumnDef
	// jsonExtracted marks the JSON columns given JSON extractions
	// (insertSelectJSONExtractions).
	jsonExtracted []bool
	doubles       []bool
	temporalTo    []*ColumnDef
	textTo        []*ColumnDef
	temporalCtx   *EvalContext
}

func (r *insertSelectRows) len() int { return len(r.rows) }

// row converts row i (once: the query's row is dropped).
func (r *insertSelectRows) row(i int) []query.Expression {
	setWarningRow(r.base + i + 1) // the conversions' warnings name the row
	row := r.rows[i]
	r.rows[i] = nil
	exprRow := make([]query.Expression, len(row))
	for j, val := range row {
		if r.jsonExtracted != nil && r.jsonExtracted[j] {
			val = jsonStringForJSONColumn(val)
		}
		if r.textFromJSON != nil && r.textFromJSON[j] != nil {
			if v, ok := jsonTemporalColumnValue(r.textFromJSON[j], r.jsonTargets[j], val, r.base+i+1); ok {
				val = v // a JSON string's text into a DATE/TIME column
			} else if v, ok := jsonNumericColumnValue(r.textFromJSON[j], r.jsonTargets[j], val, r.base+i+1); ok {
				val = v
			} else if v, ok := jsonBitColumnValue(r.textFromJSON[j], r.jsonTargets[j], val); ok {
				val = v
			} else if v, ok := jsonYearColumnValue(r.textFromJSON[j], r.jsonTargets[j], val); ok {
				val = v
			} else if r.jsonTargets[j].Type == "TEXT" {
				val = query.JSONExtractionText(r.textFromJSON[j], val)
			}
		}
		jsonTarget := false
		if r.temporalTo != nil && r.temporalTo[j] != nil {
			jsonTarget = r.temporalTo[j].Type == "JSON"
			val = r.c.temporalToNumberColumn(r.stmt.Select.Columns[j], r.temporalTo[j], val, r.temporalCtx)
		}
		if refused, ok := val.(refusedJSONNumber); ok {
			// The VALUES path refuses the literal again.
			exprRow[j] = refusedJSONExpr(refused)
			continue
		}
		if r.textTo != nil && r.textTo[j] != nil {
			val = r.c.decimalTextColumn(r.stmt.Select.Columns[j], r.textTo[j], val, r.temporalCtx)
		}
		switch val.(type) {
		case []interface{}, map[string]interface{}:
			if text, ok := query.MySQLJSONText(val); ok {
				val = text
			}
		}
		switch v := val.(type) {
		case nil:
			exprRow[j] = &query.NullLiteral{}
		case string:
			exprRow[j] = &query.StringLiteral{Value: v}
		case float64:
			exprRow[j] = &query.NumberLiteral{Value: v}
			if r.doubles != nil && r.doubles[j] && v != math.Trunc(v) && !math.IsInf(v, 0) {
				// A fractional DOUBLE (FLOAT/DOUBLE column) is written
				// as an exponent literal, so an integer column rounds it
				// half to even and a BIT column truncates it, as MySQL
				// does (doubleToIntegerColumn).
				exprRow[j] = &query.NumberLiteral{Value: v, Raw: strconv.FormatFloat(v, 'e', -1, 64)}
			}
		case int64:
			exprRow[j] = &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatInt(v, 10)}
		case int:
			exprRow[j] = &query.NumberLiteral{Value: float64(v), Raw: strconv.Itoa(v)}
		case bool:
			exprRow[j] = &query.BooleanLiteral{Value: v}
		case query.Decimal:
			// A number, exact through its text (a quotient's
			// 715827882.333333333): as a string literal it took a
			// string's conversions, so a TIME column read it as text
			// (00:00:00) where MySQL clips the number to 838:59:59.
			f, _ := toFloat64(v)
			exprRow[j] = &query.NumberLiteral{Value: f, Raw: string(v)}
		case uint64:
			exprRow[j] = &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatUint(v, 10)}
		case bitOutOfRange:
			// The DECIMAL again, which the VALUES path clips again.
			f, _ := strconv.ParseFloat(v.text, 64)
			exprRow[j] = &query.NumberLiteral{Value: f, Raw: v.text}
		case refusedZeroDate:
			// The value as written, which the VALUES path refuses again
			// naming it ('0.142857142', not the zero date).
			if f, err := strconv.ParseFloat(v.text, 64); err == nil {
				exprRow[j] = &query.NumberLiteral{Value: f, Raw: v.text}
			} else {
				exprRow[j] = &query.StringLiteral{Value: v.text}
			}
		default:
			exprRow[j] = &query.StringLiteral{Value: ValueToStringKey(v)}
		}
		if _, number := exprRow[j].(*query.NumberLiteral); jsonTarget && (number || isBoolLiteral(exprRow[j])) {
			// A number the query gave as JSON (CAST(i AS JSON), j->'$.a'):
			// still JSON, or the VALUES path refuses it (refuseJSONNumber).
			exprRow[j] = &query.CastExpr{Expr: exprRow[j], DataType: query.TokenJSON, TypeName: "JSON", Length: -1, Scale: -1}
		}
	}
	return exprRow
}

func isBoolLiteral(e query.Expression) bool {
	_, ok := e.(*query.BooleanLiteral)
	return ok
}

// insertValueSource is an INSERT's value rows: its VALUES, or its
// query's rows converted as they are read.
type insertValueSource struct {
	values [][]query.Expression
	sel    *insertSelectRows
}

func (s insertValueSource) len() int {
	if s.sel != nil {
		return s.sel.len()
	}
	return len(s.values)
}

func (s insertValueSource) row(i int) []query.Expression {
	if s.sel != nil {
		return s.sel.row(i)
	}
	return s.values[i]
}

// insertSelectDoubleColumns reports, per INSERT ... SELECT column, a
// select item MySQL types DOUBLE (a FLOAT/DOUBLE column of the FROM
// table, a DOUBLE function); nil when the select list is not plain.
func (c *Catalog) insertSelectDoubleColumns(stmt *query.InsertStmt, n int, args []interface{}) []bool {
	sel := stmt.Select
	if sel == nil || len(sel.Columns) != n {
		return nil
	}
	var cols []ColumnDef
	if sel.From != nil && sel.From.Name != "" && len(sel.Joins) == 0 {
		if t, err := c.getTableLocked(sel.From.Name); err == nil {
			cols = t.Columns
		}
	}
	ctx := NewEvalContext(c, nil, cols, args)
	out := make([]bool, n)
	any := false
	for j, item := range sel.Columns {
		if _, star := item.(*query.StarExpr); star {
			return nil
		}
		out[j] = query.ApproximateExpr(item, ctx)
		any = any || out[j]
	}
	if !any {
		return nil
	}
	return out
}

// insertSelectTemporalTargets gives, per INSERT ... SELECT column, the
// numeric target column a temporal select item converts for
// (temporalToNumberColumn) and the text target a DECIMAL item is written
// to with its scale (decimalTextColumn), with an evaluation context over
// the FROM table; nil when there is none.
func (c *Catalog) insertSelectTemporalTargets(stmt *query.InsertStmt, n int, args []interface{}) ([]*ColumnDef, []*ColumnDef, *EvalContext) {
	sel := stmt.Select
	if sel == nil || len(sel.Columns) != n || len(sel.Joins) > 0 || (sel.From != nil && sel.From.Name == "") {
		return nil, nil, nil
	}
	var srcCols []ColumnDef
	if sel.From != nil {
		// Without FROM the items read no columns: INSERT ... SELECT
		// -0.3 converts like INSERT ... VALUES (-0.3).
		src, err := c.getTableLocked(sel.From.Name)
		if err != nil {
			return nil, nil, nil
		}
		srcCols = src.Columns
	}
	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return nil, nil, nil
	}
	out := make([]*ColumnDef, n)
	text := make([]*ColumnDef, n)
	found := false
	for j, item := range sel.Columns {
		if _, star := item.(*query.StarExpr); star {
			return nil, nil, nil
		}
		var col *ColumnDef
		if len(stmt.Columns) > 0 {
			if j < len(stmt.Columns) {
				if idx := table.GetColumnIndex(stmt.Columns[j]); idx >= 0 {
					col = &table.Columns[idx]
				}
			}
		} else if j < len(table.Columns) {
			col = &table.Columns[j]
		}
		if numericTargetColumn(col) || temporalTargetColumn(col) || (col != nil && col.SQLType != "" && declaredLimitsFor(col.SQLType).isBit) || (col != nil && col.Type == "JSON") {
			// A BIT column takes an ENUM's position (statementValueForColumn),
			// a JSON column refuses numbers (refuseJSONNumber).
			out[j] = col
			found = true
		} else if col != nil && col.Type == "TEXT" && columnStoresText(col) {
			text[j] = col // a DECIMAL item keeps its scale (decimalTextColumn)
			found = true
		}
	}
	if !found {
		return nil, nil, nil
	}
	return out, text, NewEvalContext(c, nil, srcCols, args)
}

// insertSelectJSONTextColumns gives, per INSERT ... SELECT column, the
// select item when it is written to a text column (nil otherwise); nil
// when the select list cannot be matched to the columns (a *).
func (c *Catalog) insertSelectJSONTextColumns(stmt *query.InsertStmt, n int) ([]query.Expression, []*ColumnDef) {
	sel, ok := stmt.Select, stmt.Select != nil
	if !ok || len(sel.Columns) != n {
		return nil, nil
	}
	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return nil, nil
	}
	out := make([]query.Expression, n)
	targets := make([]*ColumnDef, n)
	found := false
	for j, item := range sel.Columns {
		if a, isAlias := item.(*query.AliasExpr); isAlias {
			item = a.Expr
		}
		if _, star := item.(*query.StarExpr); star {
			return nil, nil
		}
		var col *ColumnDef
		if len(stmt.Columns) > 0 {
			if j < len(stmt.Columns) {
				if idx := table.GetColumnIndex(stmt.Columns[j]); idx >= 0 {
					col = &table.Columns[idx]
				}
			}
		} else if j < len(table.Columns) {
			col = &table.Columns[j]
		}
		if col != nil && (col.Type == "TEXT" || temporalColumn(col) || (numericTargetColumn(col) || col.SQLType != "" && (declaredLimitsFor(col.SQLType).isBit || declaredLimitsFor(col.SQLType).isYear)) && query.JSONOperandKind(item) != 0) {
			out[j], targets[j] = item, col
			found = true
		}
	}
	if !found {
		return nil, nil
	}
	return out, targets
}

// insertSelectJSONExtractions marks the JSON columns an INSERT ...
// SELECT gives JSON extractions (j->'$.k', JSON_EXTRACT; through a scalar
// subquery, a derived table or a set operation too), whose string values
// are JSON strings: the column stores "v", where the bare text v was
// refused as JSON text (3140). Nil when there are none.
func (c *Catalog) insertSelectJSONExtractions(stmt *query.InsertStmt, n int) []bool {
	sel := stmt.Select
	if sel == nil {
		return nil
	}
	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return nil
	}
	targets := make([]*ColumnDef, n)
	anyJSON := false
	for j := range targets {
		if len(stmt.Columns) > 0 {
			if j < len(stmt.Columns) {
				if idx := table.GetColumnIndex(stmt.Columns[j]); idx >= 0 {
					targets[j] = &table.Columns[idx]
				}
			}
		} else if j < len(table.Columns) {
			targets[j] = &table.Columns[j]
		}
		if targets[j] != nil && targets[j].Type == "JSON" {
			anyJSON = true
		}
	}
	if !anyJSON {
		return nil
	}
	colls := c.resultCollations(sel)
	var out []bool
	for j, col := range targets {
		if col == nil || col.Type != "JSON" {
			continue
		}
		extracted := j < len(colls) && len(colls) == n && colls[j] == jsonExtractMarker
		if !extracted && len(sel.Columns) == n {
			extracted = query.JSONOperandKind(scalarSubqueryItem(unaliased(sel.Columns[j]))) == 2
		}
		if extracted {
			if out == nil {
				out = make([]bool, n)
			}
			out[j] = true
		}
	}
	return out
}

// checkUniqueConstraints verifies UNIQUE constraints for a single row.
// Returns (skipRow=true) when the row should be silently skipped (ON CONFLICT IGNORE),
// or an error for constraint violations. Handles ON CONFLICT REPLACE by deleting
// the conflicting row and its index entries.
// insertRowIndexes updates all indexes for a single inserted row, handling
// UNIQUE constraint violations with INSERT OR IGNORE/REPLACE conflict resolution.
// Returns index undo entries, whether the row should be skipped, and any error.
func (c *Catalog) insertRowIndexes(tree btree.TreeStore, table *TableDef, stmt *query.InsertStmt, key string, rowValues []interface{}, ts *catalogTxnState) ([]indexUndoEntry, bool, error) {
	// added holds every entry this call put, in or out of a transaction:
	// a later unique index that fails must take them out again. Outside a
	// transaction they were not recorded, so a row refused by its second
	// UNIQUE index left its first index's entry behind, and the value was
	// refused for good (direct path: in-memory databases).
	var added []indexUndoEntry
	skipRow := false
	for idxName, idxTree := range c.indexTrees {
		idxDef := c.indexes[idxName]
		if idxDef.TableName != stmt.Table || len(idxDef.Columns) == 0 {
			continue
		}
		indexKey, ok := buildCompositeIndexKey(table, idxDef, rowValues)
		if !ok {
			continue
		}
		// Enforce UNIQUE constraint
		if idxDef.Unique {
			if oldPKData, err := idxTree.Get([]byte(indexKey)); err == nil {
				if ignoresDuplicate(stmt, idxDef.Columns) {
					// The skipped row is a 1062 warning, as on the buffered
					// path (buildBufferedInsertIndexes).
					noteWarning(duplicateIndexRowError(table, idxDef, idxName, indexKey, rowValues))
					// Delete the already-stored row from the main table
					if err := deleteRowKey(tree, []byte(key)); err != nil {
						return added, skipRow, fmt.Errorf("failed to delete ignored row: %w", err)
					}
					// Undo any index entries already added in this loop iteration
					for _, undo := range added {
						if undo.wasAdded {
							if idxTree2, ok := c.indexTrees[undo.indexName]; ok {
								if err := idxTree2.Delete(undo.key); err != nil {
									return added, skipRow, fmt.Errorf("failed to rollback index %s for ignored row: %w", undo.indexName, err)
								}
							}
						}
					}
					skipRow = true
					return added, skipRow, nil
				} else if stmt.ConflictAction == query.ConflictReplace {
					oldPK := string(oldPKData)
					if oldPK != key {
						oldRowData, getErr := tree.Get([]byte(oldPK))
						var evictedIdxUndo []indexUndoEntry
						if getErr == nil {
							oldRow, decErr := decodeRow(oldRowData, len(table.Columns))
							if decErr == nil {
								for otherIdxName, otherIdxTree := range c.indexTrees {
									otherIdxDef := c.indexes[otherIdxName]
									if otherIdxDef.TableName == stmt.Table && len(otherIdxDef.Columns) > 0 {
										del, derr := deleteIndexEntryForRowTracked(otherIdxName, table, otherIdxDef, otherIdxTree, oldRow, []byte(oldPK))
										if derr != nil {
											return added, skipRow, fmt.Errorf("failed to delete from index %s for REPLACE: %w", otherIdxName, derr)
										}
										if del != nil {
											evictedIdxUndo = append(evictedIdxUndo, indexUndoEntry{
												indexName: del.indexName,
												key:       del.key,
												oldValue:  del.value,
												wasAdded:  false,
											})
										}
									}
								}
							}
						}
						if err := tree.Delete([]byte(oldPK)); err != nil {
							return added, skipRow, fmt.Errorf("failed to delete old row for index REPLACE: %w", err)
						}
						c.noteReplaceEviction()
						// Record an undo entry so a transaction ROLLBACK restores the
						// row this REPLACE evicted (via a UNIQUE secondary index) and
						// its index entries. Without it the evicted, previously
						// committed row was permanently lost when the txn aborted.
						if getErr == nil && ts != nil && ts.txnActive {
							c.appendUndoEntry(undoEntry{
								action:       undoDelete,
								tableName:    stmt.Table,
								key:          append([]byte(nil), oldPK...),
								oldValue:     append([]byte(nil), oldRowData...),
								indexChanges: evictedIdxUndo,
							})
						}
					}
				} else {
					return added, skipRow, duplicateIndexRowError(table, idxDef, idxName, indexKey, rowValues)
				}
			}
		}
		// For non-unique indexes, use compound key: "indexValue\x00pk"
		var idxStorageKey []byte
		if idxDef.Unique {
			idxStorageKey = []byte(indexKey)
		} else {
			idxStorageKey = []byte(indexKey + "\x00" + key)
		}
		if err := idxTree.Put(idxStorageKey, []byte(key)); err != nil {
			return added, skipRow, fmt.Errorf("failed to update index %s: %w", idxName, err)
		}
		added = append(added, indexUndoEntry{
			indexName: idxName,
			key:       idxStorageKey,
			wasAdded:  true,
		})
	}
	// Returned in and out of a transaction: the caller's statement tracker
	// (stmtInsertEntry.idxKeys) takes them out again when a later row of
	// the statement fails. Returning none outside a transaction left an
	// earlier row's unique entries behind on the direct path, refusing
	// their values (a shared prefix: any value with it) on an empty table.
	// The caller records an undo entry only inside a transaction.
	return added, skipRow, nil
}

// buildBufferedInsertIndexes constructs PendingIndexUpdate entries for a buffered
// INSERT without mutating index B-trees. It enforces UNIQUE constraints against
// both committed data and other pending writes in the same transaction.
func (c *Catalog) buildBufferedInsertIndexes(table *TableDef, stmt *query.InsertStmt, key string, rowValues []interface{}, ts *catalogTxnState) ([]PendingIndexUpdate, bool, error) {
	var idxUpdates []PendingIndexUpdate
	for idxName, idxTree := range c.indexTrees {
		idxDef := c.indexes[idxName]
		if idxDef.TableName != stmt.Table || len(idxDef.Columns) == 0 {
			continue
		}
		indexKey, ok := buildCompositeIndexKey(table, idxDef, rowValues)
		if !ok {
			continue
		}
		// Enforce UNIQUE constraint against committed data and buffered writes
		if idxDef.Unique {
			idxVal, err := idxTree.Get([]byte(indexKey))
			c.recordManagerReadTs(ts, idxName, indexKey, idxVal, nil)
			// A committed slot counts only if it was not freed by a pending delete
			// in this txn; a pending insert always counts (read-your-writes).
			netState := c.indexKeyPendingState(idxName, indexKey)
			if (err == nil && netState != -1) || netState == 1 {
				if ignoresDuplicate(stmt, idxDef.Columns) {
					noteWarning(duplicateIndexRowError(table, idxDef, idxName, indexKey, rowValues))
					return nil, true, nil
				}
				return nil, false, duplicateIndexRowError(table, idxDef, idxName, indexKey, rowValues)
			}
		}
		var idxStorageKey string
		if idxDef.Unique {
			idxStorageKey = indexKey
		} else {
			idxStorageKey = indexKey + "\x00" + key
		}
		idxUpdates = append(idxUpdates, PendingIndexUpdate{
			IndexName: idxName,
			Key:       idxStorageKey,
			Value:     []byte(key),
			Unique:    idxDef.Unique,
		})
	}
	return idxUpdates, false, nil
}

func (c *Catalog) checkUniqueConstraints(tree btree.TreeStore, table *TableDef, stmt *query.InsertStmt, rowValues []interface{}, ts *catalogTxnState) (bool, error) {
	for i, col := range table.Columns {
		if !col.Unique || rowValues[i] == nil {
			continue
		}
		if err := c.lockUniqueColumnValue(ts, table.Name, col.Name, rowValues[i]); err != nil {
			return false, err
		}

		var duplicateKey []byte

		// Try index-based lookup first (O(log n) vs full table scan)
		colLower := strings.ToLower(col.Name)
		found := false
		for idxName, idxDef := range c.indexes {
			if idxDef.TableName == stmt.Table && idxDef.Unique && !idxDef.prefixKeyed() && len(idxDef.Columns) == 1 && strings.ToLower(idxDef.Columns[0]) == colLower {
				if idxTree, ok := c.indexTrees[idxName]; ok {
					idxKey := indexColumnKey(idxDef, &table.Columns[i], rowValues[i])
					if pkData, err := idxTree.Get([]byte(idxKey)); err == nil {
						duplicateKey = append([]byte(nil), pkData...)
					}
				}
				found = true
				break
			}
		}

		// Fallback: full table scan if no unique index found
		if !found {
			// Check pending writes first (buffered mode)
			if ts != nil {
				if m, ok := ts.getPendingWriteMap()[stmt.Table]; ok {
					for _, pw := range m.all() {
						existingRow, live, err := decodeLiveRow(pw.Value, len(table.Columns))
						if err != nil {
							return false, fmt.Errorf("failed to decode pending row for UNIQUE check on table %s: %w", stmt.Table, err)
						}
						if !live {
							continue
						}
						if len(existingRow) > i && columnValuesEqual(&table.Columns[i], rowValues[i], existingRow[i]) {
							if ignoresDuplicate(stmt, []string{col.Name}) {
								return true, nil
							}
							return false, fmt.Errorf("UNIQUE constraint failed: %s", col.Name)
						}
					}
				}
			}
			iter, err := tree.Scan(nil, nil)
			if err != nil {
				return false, fmt.Errorf("failed to scan table for UNIQUE check: %w", err)
			}
			for iter.HasNext() {
				k, existingData, err := iter.Next()
				if err != nil {
					iter.Close()
					return false, fmt.Errorf("failed to read row during UNIQUE check on table %s: %w", stmt.Table, err)
				}
				existingRow, live, err := decodeLiveRow(existingData, len(table.Columns))
				if err != nil {
					iter.Close()
					return false, fmt.Errorf("failed to decode row during UNIQUE check on table %s: %w", stmt.Table, err)
				}
				if !live {
					continue
				}
				if len(existingRow) > i && columnValuesEqual(&table.Columns[i], rowValues[i], existingRow[i]) {
					duplicateKey = k
					break
				}
			}
			iter.Close()
		}

		if duplicateKey != nil {
			if ignoresDuplicate(stmt, []string{col.Name}) {
				noteWarning(duplicateColumnError(table.Name, col.Name, rowValues[i]))
				return true, nil
			} else if stmt.ConflictAction == query.ConflictReplace {
				var deletedIndexEntries []deletedIndexEntry
				oldData, getErr := tree.Get(duplicateKey)
				if getErr == nil {
					oldRow, decErr := decodeRow(oldData, len(table.Columns))
					if decErr == nil {
						for idxName, idxTree := range c.indexTrees {
							idxDef := c.indexes[idxName]
							if idxDef.TableName == stmt.Table && len(idxDef.Columns) > 0 {
								deletedEntry, delErr := deleteIndexEntryForRowTracked(idxName, table, idxDef, idxTree, oldRow, duplicateKey)
								if delErr != nil {
									if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
										return false, fmt.Errorf("failed to delete from index %s: %w; failed to restore deleted index entries: %v", idxName, delErr, restoreErr)
									}
									return false, fmt.Errorf("failed to delete from index %s: %w", idxName, delErr)
								}
								if deletedEntry != nil {
									deletedIndexEntries = append(deletedIndexEntries, *deletedEntry)
								}
							}
						}
					}
				}
				if delErr := deleteRowKey(tree, duplicateKey); delErr != nil {
					if restoreErr := restoreDeletedIndexEntries(deletedIndexEntries); restoreErr != nil {
						return false, fmt.Errorf("failed to delete duplicate row: %w; failed to restore deleted index entries: %v", delErr, restoreErr)
					}
					return false, fmt.Errorf("failed to delete duplicate row: %w", delErr)
				}
				c.noteReplaceEviction()
				// Record an undo entry so a transaction ROLLBACK restores the row
				// this REPLACE evicted (declared-UNIQUE column conflict) and its
				// index entries. Mirrors insertRowIndexes' REPLACE eviction undo.
				if getErr == nil && ts != nil && ts.txnActive {
					undoIdx := make([]indexUndoEntry, 0, len(deletedIndexEntries))
					for _, del := range deletedIndexEntries {
						undoIdx = append(undoIdx, indexUndoEntry{
							indexName: del.indexName,
							key:       del.key,
							oldValue:  del.value,
							wasAdded:  false,
						})
					}
					c.appendUndoEntry(undoEntry{
						action:       undoDelete,
						tableName:    stmt.Table,
						key:          append([]byte(nil), duplicateKey...),
						oldValue:     append([]byte(nil), oldData...),
						indexChanges: undoIdx,
					})
				}
			} else {
				return false, fmt.Errorf("UNIQUE constraint failed: %s", col.Name)
			}
		}
	}
	return false, nil
}

// checkInsertConstraints evaluates CHECK constraints for a row being inserted.
// Per SQL standard, NULL (unknown) passes; only explicit false fails.
//
// Deprecated: prefer validateRowAgainstConstraints which covers NOT NULL +
// CHECK + FOREIGN KEY in one call and is the cross-insert/update shared
// helper. Kept for callers that only need CHECK evaluation.
func (c *Catalog) checkInsertConstraints(table *TableDef, rowValues []interface{}, args []interface{}) error {
	return c.checkRowConstraints(table, rowValues, args)
}

// validateRowAgainstConstraints runs the row-level constraint checks
// (NOT NULL, CHECK, FOREIGN KEY) that must hold for any INSERT or UPDATE
// of a row. Returns a wrapped error on the first failure; the caller
// surfaces this to the user.
//
// This is the cross-insert/update shared helper that consolidates the
// NOT NULL/CHECK/FK checks previously inlined at each call site:
//
//   - INSERT (lock-free path): checkRowConstraints + checkForeignKeyConstraintsSnapshot
//   - INSERT (legacy path):     checkRowConstraints + checkForeignKeyConstraints
//   - UPDATE (snapshot path):   NOT NULL loop + checkRowConstraints + FK loop
//
// All four used to be separate code blocks; this helper extracts the
// three that don't depend on the lock state. UNIQUE constraints are
// deliberately NOT here because they require a B-tree handle and the
// pending-write map (callers already have those, and the conflict
// detection semantics are different — INSERT can return skipRow, UPDATE
// can compare against collected entries).
//
// Args: rowValues is the candidate row; args is the bound-args slice
// for evaluating CHECK expressions. Pass nil for the simple case where
// the row has no parameter placeholders.
func (c *Catalog) validateRowAgainstConstraints(table *TableDef, rowValues []interface{}, args []interface{}) error {
	if err := c.computeGeneratedColumns(table, rowValues); err != nil {
		return err
	}
	// NOT NULL — column-level; primary key columns are NOT NULL too.
	for i, col := range table.Columns {
		if (col.NotNull || col.PrimaryKey) && i < len(rowValues) && rowValues[i] == nil && !nullToImplicitDefault(table, rowValues, i) {
			return fmt.Errorf("NOT NULL constraint failed: column '%s' cannot be null", col.Name)
		}
	}
	if err := enforceColumnTypes(table, rowValues); err != nil {
		return c.firstAssignmentError(table, nil, rowValues, nil, args, err)
	}
	// CHECK — column-level + table-level (NULL passes, false fails).
	if err := c.checkRowConstraints(table, rowValues, args); err != nil {
		return err
	}
	// FOREIGN KEY — NULL values skip per SQL standard.
	return c.checkForeignKeyConstraints(table, rowValues, nil)
}

// validateRowNonFKConstraints is a focused variant of
// validateRowAgainstConstraints that runs only the NOT NULL and CHECK
// checks. Use this when the caller is going to run a separate, more
// specialized FK check (e.g. the snapshot-aware FK loop in
// checkConstraintsForUpdate, or the FK-enforcer's validateActionRow).
// Avoids duplicate FK work and lets each caller choose the right
// FK-validation strategy for its lock state.
func (c *Catalog) validateRowNonFKConstraints(table *TableDef, rowValues []interface{}, args []interface{}) error {
	if err := c.computeGeneratedColumns(table, rowValues); err != nil {
		return err
	}
	// NOT NULL — column-level; primary key columns are NOT NULL too.
	for i, col := range table.Columns {
		if (col.NotNull || col.PrimaryKey) && i < len(rowValues) && rowValues[i] == nil && !nullToImplicitDefault(table, rowValues, i) {
			return fmt.Errorf("NOT NULL constraint failed: column '%s' cannot be null", col.Name)
		}
	}
	if err := enforceColumnTypes(table, rowValues); err != nil {
		return c.firstAssignmentError(table, nil, rowValues, nil, args, err)
	}
	// CHECK — column-level + table-level.
	return c.checkRowConstraints(table, rowValues, args)
}

// impliedCheckFails reports whether the check col's type implies
// (UNSIGNED, ENUM) fails for the row, when the column also has a CHECK
// of its own: MySQL reports the type's error (1264/1265) first.
func (c *Catalog) impliedCheckFails(table *TableDef, rowValues []interface{}, col ColumnDef, args []interface{}) bool {
	if DeclaredCheck(col) == "" {
		return false
	}
	implied := implicitTypeCheck(col)
	if implied == "" {
		return false
	}
	expr, err := parseStoredExpression(implied, table.Columns)
	if err != nil {
		return false
	}
	result, err := evaluateExpression(c, rowValues, table.Columns, expr, args)
	return err == nil && result != nil && !toBool(result)
}

// onlyImpliedCheckFails reports a failed column check whose declared
// part (if any) holds, so only the check col's type implies fails.
func (c *Catalog) onlyImpliedCheckFails(table *TableDef, rowValues []interface{}, col ColumnDef, args []interface{}) bool {
	if implicitTypeCheck(col) == "" {
		return false
	}
	declared := DeclaredCheck(col)
	if declared == "" {
		return true
	}
	expr, err := parseStoredExpression(declared, table.Columns)
	if err != nil {
		return false
	}
	result, err := evaluateExpression(c, rowValues, table.Columns, expr, args)
	return err == nil && (result == nil || toBool(result))
}

// columnCheckError reports a failed column check. The check an ENUM or
// UNSIGNED type implies fails with MySQL's error for the type (1265 data
// truncated, 1264 out of range) rather than as a CHECK constraint (3819).
func columnCheckError(col ColumnDef, impliedFailed bool) error {
	if col.CheckStr != "" && (DeclaredCheck(col) == "" || impliedFailed) {
		upper := strings.ToUpper(col.SQLType)
		switch {
		// With the row of a multi-row INSERT (rowSuffix), as MySQL
		// words them; the message's default row 1 was sent for every row.
		case strings.HasPrefix(upper, "ENUM"):
			return fmt.Errorf("Data truncated for column '%s'%s", col.Name, rowSuffix()) //nolint:staticcheck // MySQL's message
		case strings.Contains(upper, "UNSIGNED"):
			return fmt.Errorf("Out of range value for column '%s'%s", col.Name, rowSuffix()) //nolint:staticcheck // MySQL's message
		}
	}
	return fmt.Errorf("CHECK constraint failed for column: %s", col.Name)
}

func (c *Catalog) checkRowConstraints(table *TableDef, rowValues []interface{}, args []interface{}) error {
	return c.checkRowConstraintsFrom(table, rowValues, nil, args)
}

// validateUpdatedRowNonFKConstraints is validateRowNonFKConstraints for an
// UPDATE's new row, whose columns that keep their old value skip the
// check their type implies (see checkRowConstraintsFrom).
func (c *Catalog) validateUpdatedRowNonFKConstraints(table *TableDef, rowValues, oldRow []interface{}, setCols []string, args []interface{}) error {
	if err := c.computeGeneratedColumns(table, rowValues); err != nil {
		return err
	}
	for i, col := range table.Columns {
		if (col.NotNull || col.PrimaryKey) && i < len(rowValues) && rowValues[i] == nil && !nullToImplicitDefault(table, rowValues, i) {
			return fmt.Errorf("NOT NULL constraint failed: column '%s' cannot be null", col.Name)
		}
	}
	if err := enforceColumnTypes(table, rowValues); err != nil {
		return c.firstAssignmentError(table, setCols, rowValues, oldRow, args, err)
	}
	if err := c.checkRowConstraintsFrom(table, rowValues, oldRow, args); err != nil {
		return c.firstAssignmentError(table, setCols, rowValues, oldRow, args, err)
	}
	return nil
}

// unchangedColumnValue reports a column an UPDATE leaves as it was.
func unchangedColumnValue(oldRow, row []interface{}, i int) bool {
	if oldRow == nil || i >= len(oldRow) || i >= len(row) || oldRow[i] == nil || row[i] == nil {
		return false
	}
	return rowKeyForDedup(oldRow[i:i+1]) == rowKeyForDedup(row[i:i+1])
}

// checkRowConstraintsFrom checks a row's CHECK constraints. With the row's
// old values (an UPDATE), a column the statement leaves unchanged skips
// the check its ENUM or UNSIGNED type implies: that check stands for
// MySQL's conversion of a written value, and a non-strict write may have
// stored the ENUM's error value ” (UPDATE of another column failed with
// 1265, as MySQL never does). A declared CHECK is still evaluated.
func (c *Catalog) checkRowConstraintsFrom(table *TableDef, rowValues, oldRow []interface{}, args []interface{}) error {
	for i, col := range table.Columns {
		if col.Check == nil {
			continue
		}
		result, err := evaluateExpression(c, rowValues, table.Columns, col.Check, args)
		if err != nil {
			return fmt.Errorf("CHECK constraint failed: %w", err)
		}
		if result != nil && !toBool(result) {
			if takeEnumZero(&rowValues[i]) && c.onlyImpliedCheckFails(table, rowValues, col, args) {
				continue // '0' stores the error value '' (catalog_enum_zero.go)
			}
			if lenientImpliedCheck(table, rowValues, col, oldRow == nil || !unchangedColumnValue(oldRow, rowValues, i)) {
				continue
			}
			if unchangedColumnValue(oldRow, rowValues, i) && c.onlyImpliedCheckFails(table, rowValues, col, args) {
				continue
			}
			err := columnCheckError(col, c.impliedCheckFails(table, rowValues, col, args))
			if strings.HasPrefix(err.Error(), "CHECK constraint failed") {
				return &CheckError{Name: checkConstraintName(table, col.Name, -1), msg: err.Error()}
			}
			return err
		}
	}
	for i, check := range table.Checks {
		if check.Check == nil || check.NotEnforced {
			continue
		}
		result, err := evaluateExpression(c, rowValues, table.Columns, check.Check, args)
		if err != nil {
			return fmt.Errorf("CHECK constraint failed: %w", err)
		}
		if result != nil && !toBool(result) {
			msg := "CHECK constraint failed"
			if check.Name != "" {
				msg += ": " + check.Name
			}
			return &CheckError{Name: checkConstraintName(table, "", i), msg: msg}
		}
	}
	return nil
}

// CheckError is a violated CHECK constraint; Name is its MySQL name (the
// generated t_chk_N for an unnamed one, as SHOW CREATE TABLE prints it),
// which the MySQL protocol reports as "Check constraint 'n' is violated."
type CheckError struct {
	Name string
	msg  string
}

func (e *CheckError) Error() string { return e.msg }

// checkConstraintName names the CHECK of column (or, with column "", the
// i-th table CHECK) the way tableChecks numbers them.
func checkConstraintName(t *TableDef, column string, i int) string {
	n := 0
	for _, col := range t.Columns {
		if declaredCheck(col) == "" {
			continue
		}
		n++
		if column != "" && strings.EqualFold(col.Name, column) {
			if col.CheckName != "" {
				return col.CheckName
			}
			return fmt.Sprintf("%s_chk_%d", checkTableName(t), n)
		}
	}
	for j, chk := range t.Checks {
		n++
		if column == "" && j == i {
			if chk.Name != "" {
				return chk.Name
			}
			return fmt.Sprintf("%s_chk_%d", checkTableName(t), n)
		}
	}
	return ""
}

// checkForeignKeyConstraints validates FOREIGN KEY references for a row.
// NULL values skip FK checking per SQL standard.
func (c *Catalog) checkForeignKeyConstraints(table *TableDef, rowValues []interface{}, ts *catalogTxnState) error {
	fke := NewForeignKeyEnforcer(c)
	for _, fk := range c.enforcedForeignKeys(table) {
		fkValues, skip := foreignKeyValuesForRow(table, fk, rowValues)
		if skip || selfUpdatedRowSatisfiesForeignKey(table, fk, rowValues, fkValues) {
			continue // a row referencing itself
		}
		found, err := fke.referencedRowExists(fk.ReferencedTable, fk.ReferencedColumns, fkValues)
		if err != nil {
			return fmt.Errorf("FOREIGN KEY constraint failed: failed to decode referenced row in table %s: %w", fk.ReferencedTable, err)
		}
		if !found {
			return childForeignKeyError(table, fk, fmt.Sprintf("FOREIGN KEY constraint failed: key %v not found in referenced table %s", fkValues, fk.ReferencedTable))
		}
	}
	return nil
}

// stmtInsertEntry is used to track successful row insertions for rollback.
type stmtInsertEntry struct {
	key     []byte
	tree    btree.TreeStore // the row's tree (its partition's); nil: the statement's
	idxKeys []stmtIndexKey
}

type stmtIndexKey struct {
	idxName string
	key     []byte
}

// rollbackStatementInserts undoes all successfully inserted rows on statement
// failure. Inside an explicit transaction it also removes undo-log entries.
func (c *Catalog) rollbackStatementInserts(tree btree.TreeStore, table *TableDef, stmtInserts []stmtInsertEntry, savedAutoIncSeq int64) error {
	var rollbackErr error
	for i := len(stmtInserts) - 1; i >= 0; i-- {
		si := stmtInserts[i]
		rowTree := tree
		if si.tree != nil {
			rowTree = si.tree
		}
		if err := deleteRowKey(rowTree, si.key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) && rollbackErr == nil {
			rollbackErr = fmt.Errorf("delete inserted row %s: %w", string(si.key), err)
		}
		for _, ik := range si.idxKeys {
			if idxTree, exists := c.indexTrees[ik.idxName]; exists {
				if err := idxTree.Delete(ik.key); err != nil && !errors.Is(err, btree.ErrKeyNotFound) && rollbackErr == nil {
					rollbackErr = fmt.Errorf("delete index %s key: %w", ik.idxName, err)
				}
			}
		}
		// The insert path added the row key to the table's vector indexes
		// immediately (applyInsertRowDirect); the rollback must remove them
		// too or rolled-back rows stay searchable via HNSW.
		if c.hasVectorIndexesForTable(table.Name) {
			if vErr := c.updateVectorIndexesForDelete(table.Name, string(si.key)); vErr != nil && rollbackErr == nil {
				rollbackErr = fmt.Errorf("remove vector index entry for inserted row %s: %w", string(si.key), vErr)
			}
		}
	}
	// A failed statement keeps the AUTO_INCREMENT values it took (as in
	// MySQL): other statements may have taken higher ones meanwhile.
	_ = savedAutoIncSeq
	return rollbackErr
}

// partitionTreeForRow returns the partition tree a row of a partitioned
// table belongs to.
func (c *Catalog) partitionTreeForRow(table *TableDef, row []interface{}) (btree.TreeStore, string, error) {
	v, err := c.partitionValue(table, row)
	if err != nil {
		return nil, "", err
	}
	name, err := table.partitionForValue(v)
	if err != nil {
		return nil, "", err
	}
	tree, ok := c.tableTrees[name]
	if !ok || tree == nil {
		return nil, "", fmt.Errorf("partition tree %s not found", name)
	}
	return tree, name, nil
}

// getInsertTargetTree returns the BTree for inserting a row
// For partitioned tables, determines the correct partition based on partition key value
func (c *Catalog) getInsertTargetTree(table *TableDef, stmt *query.InsertStmt, args []interface{}) (btree.TreeStore, string, error) {
	// If table is not partitioned, use the main table tree
	if table.Partition == nil {
		if len(stmt.Partitions) > 0 {
			return nil, "", errPartitionClauseOnPlainTable
		}
		tree, exists := c.tableTrees[table.Name]
		if !exists {
			return nil, "", ErrTableNotFound
		}
		return tree, table.Name, nil
	}

	// Every row is routed to its partition (partitionTreeForRow); the
	// statement's tree is the first partition's. Routing by the first
	// VALUES row here refused INSERT ... SELECT, NULL partition values and
	// expression partitioning.
	if len(table.Partition.Partitions) == 0 {
		return nil, "", fmt.Errorf("table '%s' has no partitions", table.Name)
	}
	partitionTreeName := table.Name + ":" + table.Partition.Partitions[0].Name

	// CreateTable and Load create every partition tree and record its root,
	// so the tree exists here. It must not be created on this path: the
	// caller holds only the read lock, and adding it wrote the shared tree map
	// and table definition while concurrent queries read them.
	tree, exists := c.tableTrees[partitionTreeName]
	if !exists || tree == nil {
		return nil, "", fmt.Errorf("partition tree %s not found", partitionTreeName)
	}
	return tree, partitionTreeName, nil
}

// nonKeyAutoIncrement reports a table with a single-column primary key
// whose AUTO_INCREMENT column is another column (SuiteCRM's cases: a char(36)
// id and `case_number int NOT NULL AUTO_INCREMENT` with a UNIQUE key). The
// counter belongs to that column, so it is numbered like a composite key's
// column (compositeAutoIncrement) and primary key values do not raise it; it
// stored 0 (then a duplicate-key error) for every row.
func nonKeyAutoIncrement(table *TableDef) bool {
	if len(table.PrimaryKey) != 1 {
		return false
	}
	for i := range table.Columns {
		if table.Columns[i].AutoIncrement {
			return !strings.EqualFold(table.Columns[i].Name, table.PrimaryKey[0])
		}
	}
	return false
}

// generatesAutoIncrement reports whether the value given for primary key
// column pkCol asks for the next AUTO_INCREMENT value: NULL, or 0 unless
// the session's sql_mode has NO_AUTO_VALUE_ON_ZERO, as in MySQL (sysbench
// and applications insert 0; mysqldump turns the mode on to keep 0 ids).
func (c *Catalog) generatesAutoIncrement(table *TableDef, pkCol string, expr query.Expression, args []interface{}) bool {
	idx := table.GetColumnIndex(pkCol)
	if idx < 0 || !table.Columns[idx].AutoIncrement {
		return false
	}
	if n, ok := expr.(*query.NumberLiteral); ok {
		return n.Value == 0 && !c.zeroAutoIncrementKept()
	}
	if _, ok := expr.(*query.NullLiteral); ok {
		return false // handled as a missing key already
	}
	val, err := evaluateExpression(c, nil, nil, expr, args)
	return err == nil && val != nil && c.autoIncrementPlaceholder(val)
}

// compositeAutoIncrement returns the AUTO_INCREMENT value a row of a table
// with a composite primary key gets (0 when it gives one): the key is built
// from the row's values, so the generated value must exist before the row
// is (an AUTO_INCREMENT column of a composite key stored 0 for every row;
// PrestaShop's ps_cms_role). A value given raises the counter past it.
func (c *Catalog) compositeAutoIncrement(table *TableDef, insertColIndices []int, valueRow []query.Expression, args []interface{}) int64 {
	col := -1
	for i := range table.Columns {
		if table.Columns[i].AutoIncrement {
			col = i
			break
		}
	}
	if col < 0 {
		return 0
	}
	valueIdx := -1
	if insertColIndices != nil {
		for i, tci := range insertColIndices {
			if tci == col {
				valueIdx = i
				break
			}
		}
	} else if col < len(valueRow) {
		valueIdx = col
	}
	if valueIdx >= 0 && valueIdx < len(valueRow) {
		if _, isDefault := valueRow[valueIdx].(*query.DefaultExpr); !isDefault {
			val, err := evaluateExpression(c, nil, nil, valueRow[valueIdx], args)
			if err != nil || !c.autoIncrementPlaceholder(val) {
				if n, ok := exactIntegerValue(val); ok {
					for {
						cur := atomic.LoadInt64(&table.AutoIncSeq)
						if n = autoIncrementRaiseTarget(n); n <= cur || atomic.CompareAndSwapInt64(&table.AutoIncSeq, cur, n) {
							break
						}
					}
				}
				return 0
			}
		}
	}
	if v, err := nextAutoIncrement(table); err == nil {
		return v
	}
	return atomic.LoadInt64(&table.AutoIncSeq)
}

// autoIncrementPlaceholder reports whether v given for an AUTO_INCREMENT
// column means "generate": NULL, or a zero number without
// NO_AUTO_VALUE_ON_ZERO.
func (c *Catalog) autoIncrementPlaceholder(v interface{}) bool {
	if v == nil {
		return true
	}
	if str, isString := v.(string); isString {
		// '0' is 0, as MySQL converts it; without strict mode any string
		// is its leading number ('' and 'abc' are 0: PrestaShop inserts
		// '' ids).
		if c.zeroAutoIncrementKept() {
			return false
		}
		if lenient, _ := lenientWrite(); lenient {
			return lenientNumber(str) == 0
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(str), 64)
		return err == nil && f == 0
	}
	f, ok := toFloat64(v)
	return ok && f == 0 && !c.zeroAutoIncrementKept()
}

// KeepZeroAutoIncrement makes the calling goroutine's INSERTs store 0 in an
// AUTO_INCREMENT column as given (sql_mode NO_AUTO_VALUE_ON_ZERO) until
// the returned function runs.
func (c *Catalog) KeepZeroAutoIncrement() func() {
	gid := goroutineID()
	depth, _ := c.zeroAutoIncKept.m.Load(gid)
	n, _ := depth.(int)
	c.zeroAutoIncKept.m.Store(gid, n+1)
	return func() {
		if n == 0 {
			c.zeroAutoIncKept.m.Delete(gid)
			return
		}
		c.zeroAutoIncKept.m.Store(gid, n)
	}
}

func (c *Catalog) zeroAutoIncrementKept() bool {
	_, kept := c.zeroAutoIncKept.m.Load(goroutineID())
	return kept
}

// displayRowKey turns a row key back into the values it encodes: integers
// lose their zero padding, strings their type tag, and the parts of a
// composite key are joined with '-', as MySQL shows them.
func displayRowKey(key string) string {
	parts := strings.Split(key, "\x00")
	for i, p := range parts {
		switch {
		case len(p) >= 2 && p[1] == ':':
			parts[i] = p[2:]
		case p != "" && strings.Trim(p, "0123456789") == "":
			if t := strings.TrimLeft(p, "0"); t != "" {
				parts[i] = t
			} else {
				parts[i] = "0"
			}
		}
	}
	return strings.Join(parts, "-")
}

// rowArenaBlock is the size of the blocks a transaction encodes its buffered
// rows into (catalogTxnState.valueDataBuf).
const rowArenaBlock = 64 << 10

// encodeRowInArena encodes a row into the transaction's arena and returns
// it as a slice whose capacity ends at its length, so an append by a reader
// cannot overwrite the next row. A full block is replaced by a new one, not
// grown: the arena used to be copied whole, with room for one more row, on
// almost every row, and every buffered row kept its copy alive, so a
// transaction of n INSERTs held O(n^2) bytes (20,000 rows ran a 3 GB
// process out of memory).
func (ts *catalogTxnState) encodeRowInArena(rowValues []interface{}, createdAt int64) ([]byte, error) {
	if cap(ts.valueDataBuf)-len(ts.valueDataBuf) < 64+len(rowValues)*16 {
		ts.valueDataBuf = make([]byte, 0, rowArenaBlock)
	}
	start := len(ts.valueDataBuf)
	buf, ok := encodeVersionedRowFast(rowValues, createdAt, ts.valueDataBuf)
	if !ok {
		return encodeVersionedRow(rowValues, nil)
	}
	ts.valueDataBuf = buf
	return buf[start:len(buf):len(buf)], nil
}

// repeatedInsertColumn refuses an INSERT that names a column twice,
// (a, a) or SET a = 1, a = 2, as MySQL's 1110 does; the last value used to
// win silently.
func repeatedInsertColumn(names []string, indices []int) error {
	for i := 1; i < len(indices); i++ {
		for j := 0; j < i; j++ {
			if indices[i] == indices[j] {
				return fmt.Errorf("Column '%s' specified twice", names[i]) //nolint:staticcheck // MySQL's message (1110)
			}
		}
	}
	return nil
}

// evaluateInsertValue evaluates one value of an INSERT row. A column name
// in it reads the row being built, as in MySQL: the value given to that
// column earlier in the list, else the column's default
// (INSERT INTO t SET a = 1, b = a + 1; VALUES (a + 2)). Such names used to
// fail with "Unknown column". The value is evaluated without the row first,
// so plain values cost nothing more.
func (c *Catalog) evaluateInsertValue(expr query.Expression, args []interface{}, table *TableDef, row []interface{}) (interface{}, error) {
	val, err := evaluateExpression(c, nil, nil, expr, args)
	if err != nil && strings.HasPrefix(err.Error(), "column not found") {
		// Columns not assigned yet read their default (a slot a later value
		// fills is still empty here).
		view := append([]interface{}(nil), row...)
		for i := range view {
			if view[i] == nil && i < len(table.Columns) && table.Columns[i].defaultExpr != nil {
				if d, derr := EvalExpression(table.Columns[i].defaultExpr, args); derr == nil {
					view[i] = hexForColumn(table.Columns[i].defaultExpr, &table.Columns[i], d)
				}
			}
		}
		return evaluateExpression(c, view, table.Columns, expr, args)
	}
	return val, err
}

// defaultReadsColumns reports whether a DEFAULT expression names a column
// of table.
func defaultReadsColumns(table *TableDef, e query.Expression) bool {
	if !isFunctionOrExpressionDefault(e) {
		return false
	}
	reads := false
	collectFDWExprColumns(e, func(name string) {
		if table.GetColumnIndex(name) >= 0 {
			reads = true
		}
	})
	return reads
}

// isFunctionOrExpressionDefault reports a DEFAULT that is not a literal.
func isFunctionOrExpressionDefault(e query.Expression) bool {
	switch e.(type) {
	case *query.StringLiteral, *query.NumberLiteral, *query.NullLiteral, *query.BooleanLiteral:
		return false
	}
	return true
}

// pinPrimaryKeyValue evaluates a non-deterministic primary key value
// (RAND(), UUID(), ...) once and returns a copy of valueRow holding the
// result as a literal. The key was computed from one evaluation and the
// stored row from another, so `INSERT INTO t VALUES (FLOOR(RAND() *
// 1000000), ...)` keyed the row under a different number than it held:
// lookups by its id missed it and CHECK TABLE reported it.
func (c *Catalog) pinPrimaryKeyValue(table *TableDef, insertColIndices []int, numInsertCols int, valueRow []query.Expression, args []interface{}) []query.Expression {
	if len(table.PrimaryKey) == 0 {
		return valueRow
	}
	copied := false
	for _, pk := range table.PrimaryKey {
		idx := -1
		if insertColIndices != nil {
			for i, tci := range insertColIndices {
				if tci >= 0 && strings.EqualFold(table.Columns[tci].Name, pk) {
					idx = i
					break
				}
			}
		} else {
			for i := 0; i < numInsertCols && i < len(table.Columns); i++ {
				if strings.EqualFold(table.Columns[i].Name, pk) {
					idx = i
					break
				}
			}
		}
		if idx < 0 || idx >= len(valueRow) || !nonDeterministicValue(valueRow[idx]) {
			continue
		}
		v, err := evaluateExpression(c, nil, nil, valueRow[idx], args)
		if err != nil {
			continue // the row's own evaluation reports it
		}
		if !copied {
			valueRow = append([]query.Expression(nil), valueRow...)
			copied = true
		}
		valueRow[idx] = query.ValueLiteral(v)
	}
	return valueRow
}

// nonDeterministicValue reports an expression whose evaluations may differ.
func nonDeterministicValue(e query.Expression) bool {
	if query.HasNonDeterministicFunction(e) {
		return true
	}
	switch x := e.(type) {
	case *query.FunctionCall:
		switch strings.ToUpper(x.Name) {
		case "UUID_SHORT", "SYSDATE", "RAND_RESEED", "RANDOM_BYTES":
			return true
		}
		for _, a := range x.Args {
			if nonDeterministicValue(a) {
				return true
			}
		}
	case *query.BinaryExpr:
		return nonDeterministicValue(x.Left) || nonDeterministicValue(x.Right)
	case *query.UnaryExpr:
		return nonDeterministicValue(x.Expr)
	case *query.CastExpr:
		return nonDeterministicValue(x.Expr)
	}
	return false
}

// rowidPrimaryKey reports an INTEGER primary key column that takes a
// generated value when an INSERT leaves it out or gives it NULL, as
// SQLite's INTEGER PRIMARY KEY does (the embedded API). MySQL protocol
// sessions (bound with BindSequentialUpdateSet) follow MySQL instead: a
// key without AUTO_INCREMENT is refused (1364 left out, 1048 NULL) or,
// non-strict, takes its implicit default 0. A generated column computes
// its value, so it never takes a row id (rows were keyed by the row id
// while the column held the computed value, and key lookups missed them).
func rowidPrimaryKey(col *ColumnDef) bool {
	return col.Type == "INTEGER" && col.Generated == "" && !updateSetSequential()
}
