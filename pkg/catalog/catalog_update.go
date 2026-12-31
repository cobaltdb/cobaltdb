package catalog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/cobaltdb/cobaltdb/pkg/security"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// updateEntry tracks a row to be updated
type updateEntry struct {
	key      []byte
	oldRow   []interface{}
	newRow   []interface{}
	treeName string // which partition tree this entry came from
	// targetTree is the partition tree the direct path moved the row to
	// (its new values route there); "" when it stayed in treeName.
	targetTree string
	// read (hasRead): the row's signature as the scan read it, for the
	// write to carry (readOnWrite).
	read    readSig
	hasRead bool
}

// updateSnapshot holds all Catalog metadata needed for the buffered UPDATE scan.
// It is built under a brief Catalog.mu RLock and then used without the lock.
type updateSnapshot struct {
	table       *TableDef
	trees       []btree.TreeStore
	treeNames   []string
	indexedRows []string
	useIndex    bool
	indexes     []indexSnapshot
	fkRefs      map[string]fkSnapshot
	triggers    []*query.CreateTriggerStmt
	// where is the statement's WHERE (uniqueHolderUpdated).
	where query.Expression
	// setCols names the SET columns in order (firstAssignmentError).
	setCols []string
	// rowBase counts the rows a chunked scan wrote already (warnings
	// name a row by its ordinal in the statement).
	rowBase int
	// readRows counts the live rows the scan read, matched or not, and
	// readRow is the current row's count: MySQL's warnings name an
	// UPDATE's row by the rows it read (0: by the rows matched).
	readRows, readRow int
	// inRead: the rows a primary key range read covers (nil: all).
	inRead func(row []interface{}) bool
	// readsOnEntries: the scan gives its entries the reads of their rows
	// (readOnWrite) rather than recording them; not when the entries are
	// rebuilt after the scan (orderedSetEvaluation).
	readsOnEntries bool
	// scanOrder: the rows are written in scan order (no ORDER BY, no
	// BEFORE UPDATE trigger changing them after the scan), so the scan
	// checks unique keys as each row's write will (statementRows).
	scanOrder bool
	// done holds the rows this statement updated so far and their unique
	// index keys.
	done statementRows
}

// statementRows is the row keys of the first n collected entries of an
// UPDATE, and each unique index's keys of their new rows.
type statementRows struct {
	n    int
	rows map[string]struct{}
	keys map[string]map[string]struct{}
}

// syncDone brings snap.done up to collected (entries a chunked scan
// handed over are no longer in it: started again).
func (snap *updateSnapshot) syncDone(table *TableDef, collected []updateEntry) {
	d := &snap.done
	if d.rows == nil || len(collected) < d.n {
		d.n, d.rows, d.keys = 0, make(map[string]struct{}), make(map[string]map[string]struct{})
	}
	for _, e := range collected[d.n:] {
		d.rows[string(e.key)] = struct{}{}
		for _, idx := range snap.indexes {
			if !idx.def.Unique || len(idx.def.Columns) == 0 {
				continue
			}
			if k, ok := buildCompositeIndexKey(table, idx.def, e.newRow); ok {
				if d.keys[idx.name] == nil {
					d.keys[idx.name] = make(map[string]struct{})
				}
				d.keys[idx.name][k] = struct{}{}
			}
		}
	}
	d.n = len(collected)
}

func (c *Catalog) Update(ctx context.Context, stmt *query.UpdateStmt, args []interface{}) (int64, int64, error) {
	return retryAfterDDL(func() (int64, int64, error) { return c.updateOnce(ctx, stmt, args) })
}

func (c *Catalog) updateOnce(ctx context.Context, stmt *query.UpdateStmt, args []interface{}) (int64, int64, error) {
	defer c.bindSubqueryCache()()
	nested := ctx != nil && ctx.Value(stmtLockKey{}) != nil
	// An autocommit UPDATE runs entirely under c.mu.RLock(), so concurrent
	// updaters would overlap and lose increments in a read-modify-write such as
	// `UPDATE t SET n = n + 1`. Serialize them. Inside an explicit transaction
	// the commit-time conflict check handles this instead.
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

	// Check for INSTEAD OF UPDATE trigger first (for views)
	if trig := c.findInsteadOfTrigger(stmt.Table, "UPDATE"); trig != nil {
		defer c.mu.RUnlock()
		return c.executeInsteadOfUpdateTrigger(ctx, trig, stmt, args)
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
		return 0, 0, fmt.Errorf("cannot update foreign table '%s'", stmt.Table)
	}

	// Handle UPDATE with JOIN or target alias. The join path models the target
	// table as a SELECT source, which lets qualified alias references resolve.
	if stmt.Alias != "" || stmt.From != nil || len(stmt.Joins) > 0 {
		defer c.mu.RUnlock()
		return c.updateWithJoinLocked(ctx, stmt, args)
	}
	stmt = c.updateInReadOrder(table, stmt)

	// PK-changing SET clauses — single- or composite-column primary keys —
	// take the buffered path as a deferred rekey (refactor.md §1.16 Phase 2
	// plus its composite extension): new-key live write + old-key tombstone,
	// both applied at commit, so uncommitted rekeys stay invisible to
	// concurrent readers until COMMIT.
	useBuffer := c.isBufferedMode()
	ts := c.getCurrentTxn()

	if !useBuffer {
		defer c.mu.RUnlock()
		return c.updateLocked(ctx, stmt, args, table)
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
	var snap updateSnapshot
	if err := c.buildUpdateSnapshot(&snap, table, stmt, args); err != nil {
		c.mu.RUnlock()
		return 0, 0, err
	}
	scanStmt := stmt
	ordered := orderedSetEvaluation(stmt)
	if ordered {
		scanStmt = setlessUpdate(stmt)
	}
	snap.readsOnEntries = !ordered
	var flush func([]updateEntry) error
	scanStart := 0
	if ts != nil && !ordered && c.updateStreams(table, stmt, &snap) {
		scanStart = ts.pendingLen()
		flush = func(chunk []updateEntry) error {
			c.mu.RLock()
			defer c.mu.RUnlock()
			if err := c.bufferUpdateEntries(table, stmt, chunk, ts, nil); err != nil {
				return err
			}
			addChangedRows(ctx, chunk)
			return nil
		}
	}
	c.mu.RUnlock()

	entries, rowsAffected, err := c.scanUpdateEntries(ctx, scanStmt, args, &snap, ts, flush)
	if err != nil {
		if flush != nil && ts.pendingLen() > scanStart {
			ts.truncatePending(scanStart)
		}
		return 0, rowsAffected, conversionFirst(err)
	}
	if ordered {
		setIdx, err := updateSetColumnIndices(table, stmt)
		if err != nil {
			return 0, 0, err
		}
		entries, rowsAffected, err = c.evaluateOrderedSet(table, stmt, entries, args, func(e updateEntry, ents *[]updateEntry, ra *int64) error {
			return c.processUpdateRowDataSnapshot(ctx, table, snap.treeNamed(e.treeName), e.treeName, e.key, e.oldRow, stmt, args, setIdx, ents, ra, &snap, ts)
		})
		if err != nil {
			return 0, rowsAffected, err
		}
	}
	c.orderUpdateEntries(table, stmt.OrderBy, entries, args)

	c.mu.RLock()
	defer c.mu.RUnlock()

	pendingWriteStartPos := 0
	if ts != nil {
		pendingWriteStartPos = ts.pendingLen()
		if flush != nil {
			pendingWriteStartPos = scanStart // the chunks written already
		}
	}
	for _, entry := range entries {
		trigErr := c.runBeforeUpdateTriggers(table, entry.newRow, args, hasBeforeTrigger(snap.triggers), func() error {
			return c.executeTriggersList(ctx, snap.triggers, "UPDATE", "BEFORE", entry.newRow, entry.oldRow, table.Columns)
		})
		if trigErr != nil {
			if ts != nil {
				ts.truncatePending(pendingWriteStartPos)
			}
			return 0, rowsAffected, fmt.Errorf("BEFORE UPDATE trigger failed: %w", trigErr)
		}
	}

	var returningRows [][]interface{}
	var returningCols []string
	if len(stmt.Returning) > 0 && rowsAffected > 0 {
		for _, entry := range entries {
			returningRow, cols, err := c.evaluateReturning(stmt.Returning, entry.newRow, table, args)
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

	var afterRow func(*updateEntry) error
	if len(snap.triggers) > 0 {
		afterRow = func(e *updateEntry) error {
			if trigErr := c.executeTriggersList(ctx, snap.triggers, "UPDATE", "AFTER", e.newRow, e.oldRow, table.Columns); trigErr != nil {
				return fmt.Errorf("AFTER UPDATE trigger failed: %w", trigErr)
			}
			return nil
		}
	}
	if err := c.bufferUpdateEntries(table, stmt, entries, ts, afterRow); err != nil {
		if ts != nil {
			ts.truncatePending(pendingWriteStartPos)
		}
		return 0, rowsAffected, err
	}

	c.invalidateQueryCache(stmt.Table)

	c.storeDMLReturning(ctx, table, stmt.Returning, returningRows, returningCols)
	addChangedRows(ctx, entries)

	return 0, rowsAffected, nil
}

func (c *Catalog) buildUpdateSnapshot(snap *updateSnapshot, table *TableDef, stmt *query.UpdateStmt, args []interface{}) error {
	snap.table = table
	snap.where = stmt.Where
	snap.setCols = updateSetColumns(stmt)
	trees, treeNames, err := c.getPartitionTreesAndNames(table, "", stmt.Where, args)
	if err != nil {
		return err
	}
	snap.trees = trees
	snap.treeNames = append(snap.treeNames[:0], treeNames...)
	if stmt.Where != nil {
		indexedRows, useIndex, err := c.useIndexForQueryWithArgs(stmt.Table, stmt.Where, args)
		if err != nil {
			return err
		}
		snap.indexedRows, snap.useIndex = indexedRows, useIndex
	} else {
		snap.indexedRows = snap.indexedRows[:0]
		snap.useIndex = false
	}
	snap.indexes = snap.indexes[:0]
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
	if len(table.ForeignKeys) > 0 {
		if snap.fkRefs == nil {
			snap.fkRefs = make(map[string]fkSnapshot, len(table.ForeignKeys))
		} else {
			clear(snap.fkRefs)
		}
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
	} else if snap.fkRefs != nil {
		clear(snap.fkRefs)
	}
	snap.triggers = c.getTriggersForTableLocked(table.Name, "UPDATE")
	snap.scanOrder = (len(stmt.OrderBy) == 0 || stmt.ReadOrder) && !hasBeforeTrigger(snap.triggers)
	snap.done = statementRows{}
	snap.readRows, snap.readRow = 0, 0
	snap.inRead = c.updateReadRange(table, stmt, args)
	return nil
}

// updateReadRange returns which rows MySQL's UPDATE reads when its WHERE
// bounds a single INTEGER primary key: the key ranges (ORed conditions
// on the key are a union of ranges, as MySQL's range optimizer reads
// them), whose rows its warnings count; nil when it reads every row.
func (c *Catalog) updateReadRange(table *TableDef, stmt *query.UpdateStmt, args []interface{}) func(row []interface{}) bool {
	if stmt.Where == nil || len(table.PrimaryKey) != 1 {
		return nil
	}
	pk := table.GetColumnIndex(table.PrimaryKey[0])
	if pk < 0 || table.Columns[pk].Type != "INTEGER" {
		return nil
	}
	names := []string{table.Name}
	if stmt.Alias != "" {
		names = []string{stmt.Alias}
	}
	isPK := pkReference(table.PrimaryKey[0], names, true)
	value := func(e query.Expression) (int64, bool) {
		switch e.(type) {
		case *query.NumberLiteral, *query.PlaceholderExpr:
			return exactIntLiteral(c.extractLiteralValue(e, args))
		}
		return 0, false
	}
	var rangeOf func(e query.Expression) ([]pkRange, bool)
	rangeOf = func(e query.Expression) ([]pkRange, bool) {
		if b, ok := e.(*query.BinaryExpr); ok && b.Operator == query.TokenOr {
			l, ok1 := rangeOf(b.Left)
			r, ok2 := rangeOf(b.Right)
			if !ok1 || !ok2 {
				return nil, false
			}
			return append(append([]pkRange(nil), l...), r...), true
		}
		return pkConjunctRange(e, isPK, value)
	}
	ranges := []pkRange{{loInf: true, hiInf: true}}
	found := false
	for _, cj := range andConjuncts(stmt.Where) {
		r, ok := rangeOf(cj)
		if !ok {
			continue // a condition on something else
		}
		found = true
		if ranges = intersectPKRanges(ranges, r); len(ranges) > maxGapRanges {
			return nil
		}
	}
	if !found {
		return nil
	}
	return func(row []interface{}) bool {
		if pk >= len(row) {
			return true
		}
		v, ok := exactIntLiteral(row[pk])
		if !ok {
			return true
		}
		for _, r := range ranges {
			if (r.loInf || v >= r.lo) && (r.hiInf || v <= r.hi) {
				return true
			}
		}
		return false
	}
}

func (c *Catalog) processUpdateRowDataSnapshot(ctx context.Context, table *TableDef, tree btree.TreeStore, treeName string, key []byte, row []interface{},
	stmt *query.UpdateStmt, args []interface{}, setColumnIndices []int, entries *[]updateEntry, rowsAffected *int64, snap *updateSnapshot, ts *catalogTxnState) error {

	// Apply Row-Level Security check for UPDATE
	if allowed, rlsErr := c.checkRowAccessLocked(ctx, stmt.Table, table.Columns, row, security.PolicyUpdate); rlsErr != nil || !allowed {
		return nil
	}

	// Make a copy of the row to update
	updatedRow := make([]interface{}, len(row))
	copy(updatedRow, row)

	// Update fields - use pre-calculated column indices. MySQL assigns a
	// single-table UPDATE's SET items left to right, each reading the
	// values assigned before it (SET a = a + 1, b = a: b gets the new a).
	evalRow := sequentialSetRow(stmt, row, updatedRow)
	setWarningColumns(stmt, table, updateSetColumns(stmt))
	warnRow := snap.rowBase + len(*entries) + 1
	if snap.readRow > 0 && len(stmt.OrderBy) == 0 {
		warnRow = snap.readRow
	}
	setWarningRow(warnRow) // so do the SET values' conversions
	for i, setClause := range stmt.Set {
		colIdx := setColumnIndices[i]
		if colIdx >= 0 {
			newVal, err := evaluateExpression(c, evalRow, table.Columns, setClause.Value, args)
			if err == nil {
				newVal = c.doubleToIntegerColumn(setClause.Value, &table.Columns[colIdx], newVal, table.Columns, evalRow, args)
				setCtx := NewEvalContext(c, evalRow, table.Columns, args)
				newVal = c.temporalToNumberColumn(setClause.Value, &table.Columns[colIdx], newVal, setCtx)
				newVal = c.decimalTextColumn(setClause.Value, &table.Columns[colIdx], newVal, setCtx)
			}
			if err != nil {
				return fmt.Errorf("failed to evaluate SET expression for column '%s': %w", setClause.Column, err)
			}
			updatedRow[colIdx] = hexForColumn(setClause.Value, &table.Columns[colIdx], newVal)
		}
	}
	if err := applyOnUpdateColumns(table.Columns, row, updatedRow, setColumnIndices); err != nil {
		return err
	}
	if allowed, rlsErr := c.checkRowCheckLocked(ctx, stmt.Table, table.Columns, updatedRow, security.PolicyUpdate); rlsErr != nil {
		return fmt.Errorf("RLS WITH CHECK failed for UPDATE: %w", rlsErr)
	} else if !allowed {
		return nil
	}

	// Check all constraints before applying the update. *entries holds the rows
	// already staged by this statement so within-statement unique collisions are caught.
	// Conversion warnings and errors name the row, as MySQL's do.
	setWarningRow(warnRow)
	err := c.checkConstraintsForUpdate(table, tree, key, row, updatedRow, snap, ts, args, treeName, *entries)
	setWarningRow(0)
	if err != nil {
		return err
	}

	*entries = append(*entries, updateEntry{
		key:      key,
		oldRow:   row,
		newRow:   updatedRow,
		treeName: treeName,
	})
	*rowsAffected++
	return nil
}

// hasUpdateUniqueConflict reports whether assigning newVal to the unique column
// at colIdx for the row keyed selfKey would duplicate the value held by another
// live row. It honors read-your-writes so the UPDATE statement and transaction
// see a consistent view:
//
//   - collected: rows already updated earlier in this same statement. Their new
//     values are the freshest and override everything else.
//   - pendingKeys: buffered writes from earlier statements in the same txn. They
//     override the committed tree.
//   - the committed tree, skipping any key superseded above (and skipping selfKey).
//
// This catches duplicates introduced purely among rows mutated in one statement
// or one transaction — which a committed-tree-only scan misses, silently
// breaking the UNIQUE invariant.
func (c *Catalog) hasUpdateUniqueConflict(tree btree.TreeStore, table *TableDef, colIdx int,
	newVal interface{}, selfKey string, pendingKeys *pendingTreeWrites, collected []updateEntry) (bool, error) {

	numCols := len(table.Columns)
	overridden := make(map[string]struct{}, len(collected))
	for i := range collected {
		ek := string(collected[i].key)
		overridden[ek] = struct{}{}
		if ek == selfKey {
			continue
		}
		nr := collected[i].newRow
		if colIdx < len(nr) && nr[colIdx] != nil && compareValues(newVal, nr[colIdx]) == 0 {
			return true, nil
		}
	}
	for k, pw := range pendingKeys.all() {
		if k == selfKey {
			continue
		}
		if _, ok := overridden[k]; ok {
			continue
		}
		vrow, live, err := decodeLiveRow(pw.Value, numCols)
		if err != nil {
			return false, fmt.Errorf("failed to decode pending row during UNIQUE check on table %s: %w", table.Name, err)
		}
		if !live {
			continue
		}
		if colIdx < len(vrow) && vrow[colIdx] != nil && compareValues(newVal, vrow[colIdx]) == 0 {
			return true, nil
		}
	}
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return false, fmt.Errorf("failed to scan table for UNIQUE check: %w", err)
	}
	defer iter.Close()
	for iter.HasNext() {
		k, existingData, err := iter.Next()
		if err != nil {
			return false, fmt.Errorf("failed to read row during UNIQUE check on table %s: %w", table.Name, err)
		}
		ks := string(k)
		if ks == selfKey {
			continue
		}
		if _, ok := overridden[ks]; ok {
			continue
		}
		if ok := pendingKeys.has(ks); ok {
			continue
		}
		vrow, live, err := decodeLiveRow(existingData, numCols)
		if err != nil {
			return false, fmt.Errorf("failed to decode row during UNIQUE check on table %s: %w", table.Name, err)
		}
		if !live {
			continue
		}
		if colIdx < len(vrow) && vrow[colIdx] != nil && compareValues(newVal, vrow[colIdx]) == 0 {
			return true, nil
		}
	}
	return false, nil
}

// checkConstraintsForUpdate validates UNIQUE, NOT NULL, CHECK, and FK constraints
// for a row update. Returns nil on success, or a descriptive error on constraint failure.
// collected holds the rows already staged by this UPDATE statement so that two rows
// driven to the same unique value within one statement (or txn) are rejected.
func (c *Catalog) checkConstraintsForUpdate(table *TableDef, tree btree.TreeStore, key []byte, oldRow, newRow []interface{}, snap *updateSnapshot, ts *catalogTxnState, args []interface{}, treeName string, collected []updateEntry) error {
	if err := c.selfReferentialUpdateRefused(table, oldRow, newRow); err != nil {
		return err
	}

	// Check UNIQUE constraints on table columns
	var pendingKeys *pendingTreeWrites
	if ts != nil {
		pendingKeys = ts.getPendingWriteMap()[treeName]
	}
	for i, col := range table.Columns {
		if col.Unique && newRow[i] != nil {
			if err := c.lockUniqueColumnValue(ts, table.Name, col.Name, newRow[i]); err != nil {
				return err
			}
			conflict, err := c.hasUpdateUniqueConflict(tree, table, i, newRow[i], string(key), pendingKeys, collected)
			if err != nil {
				return err
			}
			if conflict {
				return duplicateColumnError(table.Name, col.Name, newRow[i])
			}
		}
	}

	// Check UNIQUE INDEX constraints using the snapshot index list. Rows
	// written in scan order are checked as MySQL writes them, one by one:
	// a key a row of this statement took already, or one a row it has not
	// reached yet still holds (whether or not the WHERE matches that row),
	// fails this row (UPDATE t SET a = b reports the first such row).
	if snap.scanOrder {
		snap.syncDone(table, collected)
	}
	for _, idx := range snap.indexes {
		if !idx.def.Unique || len(idx.def.Columns) == 0 {
			continue
		}
		newIdxKey, newOk := buildCompositeIndexKey(table, idx.def, newRow)
		if !newOk {
			continue
		}
		if snap.scanOrder {
			if _, taken := snap.done.keys[idx.name][newIdxKey]; taken {
				return duplicateIndexRowError(table, idx.def, idx.name, newIdxKey, newRow)
			}
		}
		oldIdxKey, _ := buildCompositeIndexKey(table, idx.def, oldRow)
		if newIdxKey == oldIdxKey {
			continue
		}
		if idx.tree != nil && snap.scanOrder {
			if holder, ok := c.uniqueKeyHolder(ts, table, idx.def, idx.name, idx.tree, newIdxKey, pendingKeys); ok {
				if _, updated := snap.done.rows[string(holder)]; !updated && string(holder) != string(key) {
					return duplicateIndexRowError(table, idx.def, idx.name, newIdxKey, newRow)
				}
			}
		} else if idx.tree != nil {
			// The committed holder of the value no longer holds it when
			// this transaction's buffered writes deleted the key last (an
			// earlier statement updated or deleted that row): UPDATE ...
			// SET a = 7 WHERE id = 5 then SET a = 4 WHERE id = 10 failed
			// with 1062.
			if holder, ok := c.uniqueKeyHolder(ts, table, idx.def, idx.name, idx.tree, newIdxKey, pendingKeys); ok &&
				!c.uniqueHolderUpdated(table, tree, holder, pendingKeys, snap.where, args) {
				return duplicateIndexRowError(table, idx.def, idx.name, newIdxKey, newRow)
			}
		}
	}

	// Check NOT NULL + CHECK via the shared non-FK validator. The FK check
	// below uses snap.fkRefs (snapshot-aware, lock-free); the shared
	// validateRowAgainstConstraints uses the lock-based live FK table, so
	// we can't reuse it here. With a BEFORE UPDATE trigger the row is
	// validated after the trigger ran (runBeforeUpdateTriggers), as in
	// MySQL: the trigger may repair it.
	if !hasBeforeTrigger(snap.triggers) {
		if err := c.validateUpdatedRowNonFKConstraints(table, newRow, oldRow, snap.setCols, args); err != nil {
			return err
		}
	}

	// Check FOREIGN KEY constraints using the snapshot FK references
	for _, fk := range c.enforcedForeignKeys(table) {
		if !foreignKeyColumnsChanged(table, fk, oldRow, newRow) {
			continue
		}
		fkValues, skip := foreignKeyValuesForRow(table, fk, newRow)
		if skip {
			continue
		}
		refSnap, ok := snap.fkRefs[fk.ReferencedTable]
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
		found := selfUpdatedRowSatisfiesForeignKey(table, fk, newRow, fkValues)
		if !found {
			var err error
			found, err = referencedRowExistsSnapshot(refSnap.table, refSnap.tree, pendingParents, refColumns, fkValues)
			if err != nil {
				return fmt.Errorf("FOREIGN KEY constraint failed: failed to scan referenced table %s: %w", fk.ReferencedTable, err)
			}
		}
		if !found {
			return childForeignKeyError(table, fk, fmt.Sprintf("FOREIGN KEY constraint failed: key %v not found in referenced table %s", fkValues, fk.ReferencedTable))
		}
		c.lockParentRead(ts, refSnap.table, refSnap.tree, pendingParents, refColumns, fkValues)
	}

	return nil
}

func (c *Catalog) processUpdateRowSnapshot(ctx context.Context, table *TableDef, tree btree.TreeStore, treeName string, key []byte, valueData []byte,
	stmt *query.UpdateStmt, args []interface{}, setColumnIndices []int, entries *[]updateEntry, rowsAffected *int64, snap *updateSnapshot, ts *catalogTxnState) error {

	row, live, err := decodeLiveRow(valueData, len(table.Columns))
	if err != nil {
		return fmt.Errorf("update: failed to decode row in table %s: %w", table.Name, err)
	}
	if !live {
		return nil
	}
	if snap.inRead == nil || snap.inRead(row) {
		snap.readRows++
	}
	if stmt.Where != nil {
		matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
		if err != nil {
			return fmt.Errorf("WHERE evaluation error: %w", err)
		}
		if !matched {
			return nil
		}
	}
	snap.readRow = snap.readRows
	defer func() { snap.readRow = 0 }()
	return c.processUpdateRowDataSnapshot(ctx, table, tree, treeName, key, row, stmt, args, setColumnIndices, entries, rowsAffected, snap, ts)
}

// scanUpdateEntries returns the matched rows' entries. With flush, it
// hands them over every updateChunkRows rows (flush buffers them) and
// returns the rest; it then reads the transaction's pending writes as
// they were before its first chunk (updateStreams).
func (c *Catalog) scanUpdateEntries(ctx context.Context, stmt *query.UpdateStmt, args []interface{}, snap *updateSnapshot, ts *catalogTxnState, flush func([]updateEntry) error) ([]updateEntry, int64, error) {
	table := snap.table
	trees := snap.trees
	treeNames := snap.treeNames
	indexedRows := snap.indexedRows
	useIndex := snap.useIndex
	useBuffer := c.isBufferedMode()
	defer bindFieldCopies(table.Name, updateFieldCopies(table, stmt))() // catalog_field_copy.go

	// Pre-calculate column indices for SET clauses
	setColumnIndices := make([]int, len(stmt.Set))
	for i, setClause := range stmt.Set {
		setColumnIndices[i] = table.GetColumnIndex(setClause.Column)
		if setColumnIndices[i] < 0 {
			return nil, 0, fmt.Errorf("Unknown column '%s' in 'field list'", setClause.Column) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	if err := checkSetGeneratedColumns(table, setColumnIndices); err != nil {
		return nil, 0, err
	}

	var entries []updateEntry
	rowsAffected := int64(0)
	// chunk writes out the entries collected so far.
	chunk := func() error {
		if flush == nil || len(entries) < updateChunkRows {
			return nil
		}
		if err := flush(entries); err != nil {
			return err
		}
		updateChunks.Add(1)
		snap.rowBase += len(entries)
		entries = make([]updateEntry, 0, updateChunkRows)
		return nil
	}

	for treeIdx, tree := range trees {
		treeName := treeNames[treeIdx]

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
				} else if found && useBuffer && c.storedRowMatches(table, valueData, stmt.Where, args) {
					if snap.readsOnEntries {
						rd, hasRd = readOnWrite(ts, treeName, pkStr, valueData, tree)
					} else {
						c.recordManagerRead(treeName, pkStr, valueData, tree)
					}
				}
				if !found {
					continue
				}
				n := len(entries)
				if err := c.processUpdateRowSnapshot(ctx, table, tree, treeName, key, valueData, stmt, args, setColumnIndices, &entries, &rowsAffected, snap, ts); err != nil {
					return entries, rowsAffected, err
				}
				if hasRd {
					c.attachUpdateRead(entries, n, rd, treeName, pkStr, valueData, tree)
				}
				if err := chunk(); err != nil {
					return entries, rowsAffected, err
				}
			}
			continue
		}

		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return entries, 0, fmt.Errorf("failed to scan table for UPDATE: %w", err)
		}
		seenPending := make(map[string]bool)

		for iter.HasNext() {
			key, valueData, err := iter.Next()
			if err != nil {
				iter.Close()
				return entries, rowsAffected, fmt.Errorf("failed to read table for UPDATE: %w", err)
			}
			k := string(key)
			fromPending := false
			if pwValue, ok := pendingKeys.get(k); ok {
				valueData = pwValue.Value
				seenPending[k] = true
				fromPending = true
			}

			row, live, err := decodeLiveRow(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return entries, rowsAffected, fmt.Errorf("update: failed to decode row in table %s: %w", table.Name, err)
			}
			if !live {
				continue
			}
			if snap.inRead == nil || snap.inRead(row) {
				snap.readRows++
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

			var rd readSig
			hasRd := false
			if !fromPending && useBuffer {
				if snap.readsOnEntries {
					rd, hasRd = readOnWrite(ts, treeName, k, valueData, tree)
				} else {
					c.recordManagerRead(treeName, k, valueData, tree)
				}
			}
			if !fromPending {
				// The entry keeps the row: decoded from a copy of its bytes,
				// it does not keep the scan's value blocks (and every other
				// row in them) alive until the statement ends.
				row = ownedRow(row, bytes.Clone(valueData), len(table.Columns))
			}

			n := len(entries)
			snap.readRow = snap.readRows
			err = c.processUpdateRowDataSnapshot(ctx, table, tree, treeName, key, row, stmt, args, setColumnIndices, &entries, &rowsAffected, snap, ts)
			snap.readRow = 0
			if err != nil {
				iter.Close()
				return entries, rowsAffected, err
			}
			if hasRd {
				c.attachUpdateRead(entries, n, rd, treeName, k, valueData, tree)
			}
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
				row, live, err := decodeLiveRow(valueData, len(table.Columns))
				if err != nil {
					return entries, rowsAffected, fmt.Errorf("update: failed to decode pending row in table %s: %w", table.Name, err)
				}
				if !live {
					continue
				}
				if snap.inRead == nil || snap.inRead(row) {
					snap.readRows++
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
				snap.readRow = snap.readRows
				err = c.processUpdateRowDataSnapshot(ctx, table, tree, treeName, key, row, stmt, args, setColumnIndices, &entries, &rowsAffected, snap, ts)
				snap.readRow = 0
				if err != nil {
					return entries, rowsAffected, err
				}
				if err := chunk(); err != nil {
					return entries, rowsAffected, err
				}
			}
		}
	}

	return entries, rowsAffected, nil
}

func (c *Catalog) updateLocked(ctx context.Context, stmt *query.UpdateStmt, args []interface{}, tableArg ...*TableDef) (int64, int64, error) {
	// Check for INSTEAD OF UPDATE trigger first (for views)
	if trig := c.findInsteadOfTrigger(stmt.Table, "UPDATE"); trig != nil {
		return c.executeInsteadOfUpdateTrigger(ctx, trig, stmt, args)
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
		return 0, 0, fmt.Errorf("cannot update foreign table '%s'", stmt.Table)
	}
	defer bindErrorTable(table)()

	// Handle UPDATE with JOIN or target alias. The join path models the target
	// table as a SELECT source, which lets qualified alias references resolve.
	if stmt.Alias != "" || stmt.From != nil || len(stmt.Joins) > 0 {
		return c.updateWithJoinLocked(ctx, stmt, args)
	}
	defer bindFieldCopies(table.Name, updateFieldCopies(table, stmt))()
	stmt = c.updateInReadOrder(table, stmt)

	// PK-changing SET clauses — single- or composite-column primary keys —
	// take the buffered path as a deferred rekey (refactor.md §1.16 Phase 2
	// plus its composite extension): new-key live write + old-key tombstone,
	// both applied at commit, so uncommitted rekeys stay invisible to
	// concurrent readers until COMMIT.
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

	// Pre-calculate column indices for SET clauses
	setColumnIndices := make([]int, len(stmt.Set))
	for i, setClause := range stmt.Set {
		setColumnIndices[i] = table.GetColumnIndex(setClause.Column)
		if setColumnIndices[i] < 0 {
			return 0, 0, fmt.Errorf("Unknown column '%s' in 'field list'", setClause.Column) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	if err := checkSetGeneratedColumns(table, setColumnIndices); err != nil {
		return 0, 0, err
	}

	// Check if we can use an index for the WHERE clause
	var indexedRows []string
	useIndex := false
	if stmt.Where != nil {
		var idxErr error
		indexedRows, useIndex, idxErr = c.useIndexForQueryWithArgs(stmt.Table, stmt.Where, args)
		if idxErr != nil {
			return 0, 0, idxErr
		}
	}

	// Phase 1: resolve which rows match the WHERE clause and build
	// the per-row update entries. This is the heaviest phase in
	// updateLocked: it walks all partition trees, overlays pending
	// writes, decodes rows, evaluates WHERE, and produces
	// (entries, rowsAffected).
	scanStmt := stmt
	ordered := orderedSetEvaluation(stmt)
	if ordered {
		scanStmt = setlessUpdate(stmt)
	}
	entries, rowsAffected, err := c.resolveUpdateTargetRows(
		ctx, scanStmt, table, trees, treeNames, indexedRows, useIndex,
		setColumnIndices, ts, useBuffer, args,
	)
	if err != nil {
		return 0, rowsAffected, conversionFirst(err)
	}
	if ordered {
		entries, rowsAffected, err = c.evaluateOrderedSet(table, stmt, entries, args, func(e updateEntry, ents *[]updateEntry, ra *int64) error {
			tree := trees[0]
			for i, n := range treeNames {
				if n == e.treeName {
					tree = trees[i]
				}
			}
			return c.processUpdateRowData(ctx, table, tree, e.treeName, e.key, e.oldRow, stmt, args, setColumnIndices, ents, ra, 0)
		})
		if err != nil {
			return 0, rowsAffected, err
		}
	}
	c.orderUpdateEntries(table, stmt.OrderBy, entries, args)

	// Track pending-write start position for statement-level rollback
	// in buffered mode. Both phase 2 and phase 3 may need to roll
	// pending writes back to this marker.
	pendingWriteStartPos := 0
	if ts != nil {
		pendingWriteStartPos = ts.pendingLen()
	}

	// Phase 2: validate constraints — execute BEFORE UPDATE triggers
	// and evaluate the RETURNING projection. Both run before the
	// mutations are committed so a trigger failure or RETURNING
	// error can short-circuit cleanly with a pending-write rollback.
	returningRows, returningCols, err := c.validateUpdateConstraints(
		ctx, stmt, table, entries, rowsAffected, ts, pendingWriteStartPos, args,
	)
	if err != nil {
		return 0, rowsAffected, err
	}

	// Phase 3: apply the collected updates to the storage layer,
	// execute AFTER UPDATE triggers, invalidate the query cache, and
	// publish the RETURNING result for the executor.
	if err := c.applyUpdateIndexes(
		ctx, stmt, table, entries, ts, txnActive, useBuffer,
		pendingWriteStartPos, returningRows, returningCols,
	); err != nil {
		return 0, rowsAffected, err
	}
	addChangedRows(ctx, entries)

	return 0, rowsAffected, nil
}

// resolveUpdateTargetRows is phase 1 of updateLocked: it walks every
// partition tree, overlays pending writes (so buffered-mode updates see
// their own prior mutations), evaluates the WHERE clause, and assembles
// the per-row updateEntry slice. It also counts rowsAffected.
//
// Two scan paths are supported:
//   - Index path: when the WHERE clause is index-eligible, the helper
//     restricts itself to indexedRows and overlays each row's pending
//     write before re-checking WHERE (the index may return a superset
//     for composite prefix matches).
//   - Full-scan path: a TreeIterator walks the entire B-tree. Pending
//     writes that were not visited during the scan are processed in
//     deterministic key order afterwards so buffered-mode updates
//     correctly pick up prior inserts/updates from the same txn.
//
// Returns the entries slice and the running rowsAffected count. Any
// error short-circuits the caller with the current count.
func (c *Catalog) resolveUpdateTargetRows(
	ctx context.Context,
	stmt *query.UpdateStmt,
	table *TableDef,
	trees []btree.TreeStore,
	treeNames []string,
	indexedRows []string,
	useIndex bool,
	setColumnIndices []int,
	ts *catalogTxnState,
	useBuffer bool,
	args []interface{},
) ([]updateEntry, int64, error) {
	var entries []updateEntry
	rowsAffected := int64(0)
	read := 0 // the live rows read, matched or not
	inRead := c.updateReadRange(table, stmt, args)

	for treeIdx, tree := range trees {
		treeName := treeNames[treeIdx]

		// Collect pending writes for this tree to overlay in scan.
		var pendingKeys *pendingTreeWrites
		if ts != nil {
			pendingKeys = ts.getPendingWriteMap()[treeName]
		}

		// If we have indexed rows, only process those specific rows
		if useIndex {
			for _, pkStr := range indexedRows {
				key := []byte(pkStr)
				valueData, err := tree.Get(key)
				found := err == nil && valueData != nil
				// Overlay pending write
				if pwValue, ok := pendingKeys.get(pkStr); ok {
					valueData = pwValue.Value
					found = true
				} else if found && useBuffer && c.storedRowMatches(table, valueData, stmt.Where, args) {
					c.recordManagerRead(treeName, pkStr, valueData, tree)
				}
				if !found {
					continue
				}
				if err := c.processUpdateRow(ctx, table, tree, treeName, key, valueData, stmt, args, setColumnIndices, &entries, &rowsAffected, &read, inRead); err != nil {
					return nil, rowsAffected, err
				}
			}
			continue
		}

		// Full table scan path
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return nil, 0, fmt.Errorf("failed to scan table for UPDATE: %w", err)
		}
		seenPending := make(map[string]bool)

		for iter.HasNext() {
			key, valueData, err := iter.Next()
			if err != nil {
				iter.Close()
				return nil, rowsAffected, fmt.Errorf("failed to read table for UPDATE: %w", err)
			}
			k := string(key)
			fromPending := false
			if pwValue, ok := pendingKeys.get(k); ok {
				valueData = pwValue.Value
				seenPending[k] = true
				fromPending = true
			}

			// Decode row with version info
			row, live, err := decodeLiveRow(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return nil, rowsAffected, fmt.Errorf("update: failed to decode row in table %s: %w", table.Name, err)
			}
			// Skip soft-deleted rows (decodeLiveRow already filters; if !live, continue)
			if !live {
				continue
			}
			if inRead == nil || inRead(row) {
				read++
			}

			// Apply WHERE clause if present
			if stmt.Where != nil {
				matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
				if err != nil {
					return nil, rowsAffected, fmt.Errorf("WHERE evaluation error: %w", err)
				}
				if !matched {
					continue // Skip row that doesn't match WHERE condition
				}
			}

			if !fromPending && useBuffer {
				c.recordManagerRead(treeName, string(key), valueData, tree)
			}

			if err := c.processUpdateRowData(ctx, table, tree, treeName, key, row, stmt, args, setColumnIndices, &entries, &rowsAffected, read); err != nil {
				return nil, rowsAffected, err
			}
		}
		iter.Close()

		// Process pending inserts/updates not present in B-tree
		var pendingKeyList []string
		for k := range pendingKeys.keys() {
			if !seenPending[k] {
				pendingKeyList = append(pendingKeyList, k)
			}
		}
		sort.Strings(pendingKeyList)
		if pendingKeys != nil {
			for _, k := range pendingKeyList {
				key := []byte(k)
				valueData := pendingKeys.at(k).Value
				row, live, err := decodeLiveRow(valueData, len(table.Columns))
				if err != nil {
					return nil, rowsAffected, fmt.Errorf("update: failed to decode pending row in table %s: %w", table.Name, err)
				}
				if !live {
					continue
				}
				if inRead == nil || inRead(row) {
					read++
				}
				if stmt.Where != nil {
					matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
					if err != nil {
						return nil, rowsAffected, fmt.Errorf("WHERE evaluation error: %w", err)
					}
					if !matched {
						continue
					}
				}
				if err := c.processUpdateRowData(ctx, table, tree, treeName, key, row, stmt, args, setColumnIndices, &entries, &rowsAffected, read); err != nil {
					return nil, rowsAffected, err
				}
			}
		}
	}
	return entries, rowsAffected, nil
}

// validateUpdateConstraints is phase 2 of updateLocked: it runs the
// BEFORE UPDATE triggers and evaluates the RETURNING projection. Both
// run before the mutations are committed, so a trigger failure or
// RETURNING error can short-circuit with a pending-write rollback to
// the marker captured at the start of the UPDATE.
//
// BEFORE triggers see entry.newRow so they can reject the planned
// mutation. RETURNING runs only when rowsAffected > 0 — projecting
// from an empty entry list is a no-op (we still return an empty
// projection and let the caller publish it).
//
// On error, the helper rolls back pending writes to pendingWriteStartPos
// before returning. The caller decides whether to propagate the error
// or continue with another path.
func (c *Catalog) validateUpdateConstraints(
	ctx context.Context,
	stmt *query.UpdateStmt,
	table *TableDef,
	entries []updateEntry,
	rowsAffected int64,
	ts *catalogTxnState,
	pendingWriteStartPos int,
	args []interface{},
) ([][]interface{}, []string, error) {
	hasBefore := c.hasBeforeTriggerLocked(stmt.Table, "UPDATE")
	for _, entry := range entries {
		trigErr := c.runBeforeUpdateTriggers(table, entry.newRow, args, hasBefore, func() error {
			return c.executeTriggers(ctx, stmt.Table, "UPDATE", "BEFORE", entry.newRow, entry.oldRow, table.Columns)
		})
		if trigErr != nil {
			if ts != nil {
				ts.truncatePending(pendingWriteStartPos)
			}
			return nil, nil, fmt.Errorf("BEFORE UPDATE trigger failed: %w", trigErr)
		}
	}

	var returningRows [][]interface{}
	var returningCols []string
	if len(stmt.Returning) > 0 && rowsAffected > 0 {
		for _, entry := range entries {
			returningRow, cols, err := c.evaluateReturning(stmt.Returning, entry.newRow, table, args)
			if err != nil {
				if ts != nil {
					ts.truncatePending(pendingWriteStartPos)
				}
				return nil, nil, fmt.Errorf("RETURNING clause failed: %w", err)
			}
			returningRows = append(returningRows, returningRow)
			if returningCols == nil {
				returningCols = cols
			}
		}
	}
	return returningRows, returningCols, nil
}

// applyUpdateIndexes is phase 3 of updateLocked: it dispatches the
// collected entries to either the buffered path (bufferUpdateEntries)
// or the direct path (applyUpdateEntries), runs the AFTER UPDATE
// triggers, invalidates the query cache for the affected table, and
// publishes the RETURNING result for the executor.
//
// The buffered path uses pending-write rollback on trigger failure,
// while the direct path replays the undo log (applyUpdateEntries owns
// its own rollback). The helper centralises that asymmetry so
// updateLocked is left with a single linear call sequence.
func (c *Catalog) applyUpdateIndexes(
	ctx context.Context,
	stmt *query.UpdateStmt,
	table *TableDef,
	entries []updateEntry,
	ts *catalogTxnState,
	txnActive bool,
	useBuffer bool,
	pendingWriteStartPos int,
	returningRows [][]interface{},
	returningCols []string,
) error {
	// Apply collected updates; each row's AFTER UPDATE triggers run right
	// after its write. A trigger error rolls the statement back like any
	// write error (pending writes truncated, or applyUpdateEntries' undo).
	var afterRow func(*updateEntry) error
	if len(c.getTriggersForTableLocked(stmt.Table, "UPDATE")) > 0 {
		afterRow = func(e *updateEntry) error {
			if trigErr := c.executeTriggers(ctx, stmt.Table, "UPDATE", "AFTER", e.newRow, e.oldRow, table.Columns); trigErr != nil {
				return fmt.Errorf("AFTER UPDATE trigger failed: %w", trigErr)
			}
			return nil
		}
	}
	if useBuffer {
		if err := c.bufferUpdateEntries(table, stmt, entries, ts, afterRow); err != nil {
			if ts != nil {
				ts.truncatePending(pendingWriteStartPos)
			}
			return err
		}
	} else {
		if err := c.applyUpdateEntries(ctx, table, stmt, entries, ts, txnActive, afterRow); err != nil {
			return err
		}
	}

	// Invalidate query cache for the affected table
	c.invalidateQueryCache(stmt.Table)

	// Store returning rows for retrieval
	c.storeDMLReturning(ctx, table, stmt.Returning, returningRows, returningCols)

	return nil
}

func (c *Catalog) updateWithJoinLocked(ctx context.Context, stmt *query.UpdateStmt, args []interface{}) (int64, int64, error) {
	targetTable, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return 0, 0, err
	}

	if _, exists := c.tableTrees[stmt.Table]; !exists {
		return 0, 0, ErrTableNotFound
	}

	// Build a SELECT statement from the UPDATE to execute the join. Select
	// target columns AND columns from every source table referenced in
	// FROM/JOIN so that SET expressions can reference source-table columns
	// (e.g. UPDATE t SET x = s.y FROM s WHERE t.id = s.id).
	var selectColumns []query.Expression
	var joinedColDefs []ColumnDef
	targetAlias := stmt.Table
	if stmt.Alias != "" {
		targetAlias = stmt.Alias
	}
	for _, col := range targetTable.Columns {
		selectColumns = append(selectColumns, &query.QualifiedIdentifier{Table: targetAlias, Column: col.Name})
		cd := col
		cd.sourceTbl = targetAlias
		joinedColDefs = append(joinedColDefs, cd)
	}

	// Collect source table references (FROM + JOINs).
	var sourceRefs []*query.TableRef
	if stmt.From != nil {
		sourceRefs = append(sourceRefs, stmt.From)
	}
	for _, j := range stmt.Joins {
		if j != nil && j.Table != nil {
			sourceRefs = append(sourceRefs, j.Table)
		}
	}
	// The tables a multi-table UPDATE may set columns of, by alias.
	type joinedTable struct {
		name   string
		def    *TableDef
		offset int
	}
	joinedTables := map[string]joinedTable{}
	for _, tref := range sourceRefs {
		if names := c.derivedSourceColumns(tref, args); names != nil {
			// A derived table or CTE: its columns are selected too, so SET
			// can read them (Joomla's nested-set publish: UPDATE t INNER
			// JOIN (SELECT ... AS newPublished ... GROUP BY ...) AS c2
			// SET state = c2.newPublished). They cannot be set.
			for _, name := range names {
				selectColumns = append(selectColumns, &query.QualifiedIdentifier{Table: tref.Alias, Column: name})
				joinedColDefs = append(joinedColDefs, ColumnDef{Name: name, Type: "ANY", sourceTbl: tref.Alias})
			}
			continue
		}
		srcTable, srcErr := c.getTableLocked(tref.Name)
		if srcErr != nil {
			continue // Source we cannot introspect here
		}
		tableAlias := tref.Name
		if tref.Alias != "" {
			tableAlias = tref.Alias
		}
		joinedTables[strings.ToLower(tableAlias)] = joinedTable{name: tref.Name, def: srcTable, offset: len(selectColumns)}
		for _, col := range srcTable.Columns {
			selectColumns = append(selectColumns, &query.QualifiedIdentifier{Table: tableAlias, Column: col.Name})
			cd := col
			cd.sourceTbl = tableAlias
			joinedColDefs = append(joinedColDefs, cd)
		}
	}

	selectStmt := &query.SelectStmt{
		Columns: selectColumns,
		From:    &query.TableRef{Name: stmt.Table, Alias: stmt.Alias},
		Joins:   stmt.Joins,
		Where:   stmt.Where,
	}

	// If FROM clause exists, use it as the main table and add target as first join
	if stmt.From != nil {
		selectStmt.From = stmt.From
		// Add target table as first join with no condition
		selectStmt.Joins = append([]*query.JoinClause{{
			Type:  query.TokenJoin,
			Table: &query.TableRef{Name: stmt.Table, Alias: stmt.Alias},
		}}, stmt.Joins...)
	}

	// Execute the join to find matching rows
	_, resultRows, err := c.selectLocked(selectStmt, args)
	if err != nil {
		return 0, 0, fmt.Errorf("failed to execute UPDATE join: %w", err)
	}

	// SET t.col for another joined table updates that table too (MySQL's
	// multi-table UPDATE): every table's new values come from the same
	// joined rows, read before any of them is updated.
	targetSets := []*query.SetClause{}
	otherSets := map[string][]*query.SetClause{}
	var otherOrder []string
	for _, set := range stmt.Set {
		q := strings.ToLower(set.Table)
		if q == "" && targetTable.GetColumnIndex(set.Column) >= 0 {
			// Unqualified and also in another joined table: ambiguous.
			for alias, jt := range joinedTables {
				if alias != strings.ToLower(targetAlias) && jt.def != nil && jt.def != targetTable && jt.def.GetColumnIndex(set.Column) >= 0 {
					return 0, 0, fmt.Errorf("Column '%s' in field list is ambiguous", set.Column) //nolint:staticcheck // MySQL's message (1052)
				}
			}
		}
		if q == "" && targetTable.GetColumnIndex(set.Column) < 0 {
			// An unqualified column the target lacks belongs to the one
			// joined table that has it (UPDATE t1, t2 SET f1 = 3, f2 = 3).
			owner := ""
			for alias, jt := range joinedTables {
				if jt.def != nil && jt.def.GetColumnIndex(set.Column) >= 0 {
					if owner != "" {
						return 0, 0, fmt.Errorf("Column '%s' in field list is ambiguous", set.Column) //nolint:staticcheck // MySQL's message (1052)
					}
					owner = alias
				}
			}
			if owner == "" {
				return 0, 0, fmt.Errorf("Unknown column '%s' in 'field list'", set.Column) //nolint:staticcheck // MySQL's message (1054)
			}
			q = owner
		}
		if q == "" || strings.EqualFold(set.Table, targetAlias) || strings.EqualFold(set.Table, stmt.Table) {
			if set.Table != "" && targetTable.GetColumnIndex(set.Column) < 0 {
				return 0, 0, fmt.Errorf("Unknown column '%s.%s' in 'field list'", set.Table, set.Column) //nolint:staticcheck // MySQL's message (1054)
			}
			targetSets = append(targetSets, set)
			continue
		}
		jt, ok := joinedTables[q]
		if !ok {
			return 0, 0, fmt.Errorf("unknown table '%s' in UPDATE SET", set.Table)
		}
		if jt.def != nil && jt.def.GetColumnIndex(set.Column) < 0 {
			return 0, 0, fmt.Errorf("Unknown column '%s.%s' in 'field list'", set.Table, set.Column) //nolint:staticcheck // MySQL's message (1054)
		}
		if _, seen := otherSets[q]; !seen {
			otherOrder = append(otherOrder, q)
		}
		otherSets[q] = append(otherSets[q], set)
	}
	// An unqualified name in a SET value that two joined tables have is
	// 1052 'in field list', as MySQL resolves the values after the ON
	// and WHERE conditions and the SET targets (SET a.x = v with v in
	// both tables).
	if err := c.checkAmbiguousSetValues(stmt, selectStmt); err != nil {
		return 0, 0, err
	}
	// SET a.x = b.y of a VARCHAR into a VARCHAR is a field copy
	// (catalog_field_copy.go).
	for _, set := range stmt.Set {
		dstTable, dstName := targetTable, stmt.Table
		if q := strings.ToLower(set.Table); q != "" && !strings.EqualFold(set.Table, targetAlias) && !strings.EqualFold(set.Table, stmt.Table) {
			jt, ok := joinedTables[q]
			if !ok || jt.def == nil {
				continue
			}
			dstTable, dstName = jt.def, jt.name
		}
		i := dstTable.GetColumnIndex(set.Column)
		if i < 0 {
			continue
		}
		var src *ColumnDef
		switch v := set.Value.(type) {
		case *query.QualifiedIdentifier:
			if strings.EqualFold(v.Table, targetAlias) || strings.EqualFold(v.Table, stmt.Table) {
				src = columnRefIn(v, targetTable, v.Table)
			} else if jt, ok := joinedTables[strings.ToLower(v.Table)]; ok && jt.def != nil {
				src = columnRefIn(v, jt.def, v.Table)
			}
		case *query.Identifier:
			src = columnRefIn(v, targetTable)
			for _, jt := range joinedTables {
				if jt.def != nil && jt.def != targetTable {
					if s := columnRefIn(v, jt.def); s != nil {
						src = s
					}
				}
			}
		}
		if fieldCopyTypes(src, &dstTable.Columns[i]) {
			defer bindFieldCopies(dstName, []string{set.Column})()
		}
	}
	var total int64
	if len(targetSets) > 0 {
		single := c.joinedUpdateAsSingle(stmt.Table, targetTable, 0, targetSets, stmt.Returning, resultRows, joinedColDefs, args)
		n, err := c.runJoinedUpdate(ctx, single, stmt.Ignore, targetTable, 0, resultRows, args)
		if err != nil {
			return 0, total, err
		}
		total += n
	}
	for _, q := range otherOrder {
		jt := joinedTables[q]
		single := c.joinedUpdateAsSingle(jt.name, jt.def, jt.offset, otherSets[q], nil, resultRows, joinedColDefs, args)
		n, err := c.runJoinedUpdate(ctx, single, stmt.Ignore, jt.def, jt.offset, resultRows, args)
		if err != nil {
			return 0, total, err
		}
		total += n
	}
	return 0, total, nil
}

// runJoinedUpdate runs the single-table UPDATE a multi-table UPDATE built
// for one of its tables. With IGNORE (UPDATE IGNORE a, b ...) each target
// row is updated by its own statement and a row a duplicate key or a
// foreign key refuses is left as it is, as MySQL does; the IGNORE used to
// be dropped, so the first such row failed the whole statement.
func (c *Catalog) runJoinedUpdate(ctx context.Context, single *query.UpdateStmt, ignore bool, table *TableDef, offset int, resultRows [][]interface{}, args []interface{}) (int64, error) {
	if !ignore {
		_, n, err := c.updateLocked(ctx, single, args)
		return n, err
	}
	ncols := len(table.Columns)
	seen := make(map[string]bool, len(resultRows))
	var total int64
	for _, row := range resultRows {
		if len(row) < offset+ncols {
			continue
		}
		target := row[offset : offset+ncols]
		fp := rowKeyForDedup(target)
		if seen[fp] {
			continue
		}
		seen[fp] = true
		one := *single
		var only query.Expression = &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
			ec, ok := ev.(*EvalContext)
			return ok && rowKeyForDedup(ec.Row) == fp, nil
		}}
		if len(table.PrimaryKey) == 1 {
			if pkIdx := table.GetColumnIndex(table.PrimaryKey[0]); pkIdx >= 0 {
				only = &query.BinaryExpr{Left: &query.InExpr{Expr: &query.Identifier{Name: table.PrimaryKey[0]},
					List: []query.Expression{&query.NullLiteral{}, valueToExpr(target[pkIdx])}}, Operator: query.TokenAnd, Right: only}
			}
		}
		one.Where = &query.BinaryExpr{Left: only, Operator: query.TokenAnd, Right: single.Where}
		_, n, err := c.updateLocked(ctx, &one, args)
		if err != nil {
			if ignorableRowError(err) {
				continue
			}
			return total, err
		}
		total += n
	}
	return total, nil
}

// ignorableRowError reports whether err is a per-row failure IGNORE skips:
// a duplicate key or a foreign key violation.
func ignorableRowError(err error) bool {
	var dup *DuplicateKeyError
	var fk *ForeignKeyError
	return errors.As(err, &dup) || errors.As(err, &fk) ||
		errors.Is(err, ErrForeignKeyViolation) || errors.Is(err, ErrReferencedRowExists)
}

// joinedUpdateAsSingle is the single-table UPDATE of table (whose columns
// sit at offset in the joined rows) that applies sets to the rows the
// join found. The rows are identified by their values (the join reads
// them through the transaction's pending writes, as the UPDATE does) and
// updated by the normal single-table path, which owns buffering, undo and
// UNIQUE, foreign-key and CHECK validation. Each SET expression is
// evaluated over the first joined row of its target row.
func (c *Catalog) joinedUpdateAsSingle(tableName string, table *TableDef, offset int, sets []*query.SetClause,
	returning []query.Expression, resultRows [][]interface{}, joinedColDefs []ColumnDef, args []interface{}) *query.UpdateStmt {
	n := len(table.Columns)
	joinedByRow := make(map[string][]interface{}, len(resultRows))
	for _, row := range resultRows {
		if len(row) < offset+n {
			continue
		}
		fp := rowKeyForDedup(row[offset : offset+n])
		if _, seen := joinedByRow[fp]; !seen {
			joinedByRow[fp] = row
		}
	}
	joinedFor := func(ev query.Evaluator) ([]interface{}, error) {
		ctx, ok := ev.(*EvalContext)
		if !ok {
			return nil, fmt.Errorf("UPDATE join: unexpected evaluator %T", ev)
		}
		return joinedByRow[rowKeyForDedup(ctx.Row)], nil
	}
	single := &query.UpdateStmt{Table: tableName, Returning: returning}
	for _, set := range sets {
		expr := set.Value
		var target *ColumnDef
		if idx := table.GetColumnIndex(set.Column); idx >= 0 {
			target = &table.Columns[idx]
		}
		single.Set = append(single.Set, &query.SetClause{Column: set.Column, Value: &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
			joined, err := joinedFor(ev)
			if err != nil || joined == nil {
				return nil, err
			}
			evalRow, evalCols := joined, joinedColDefs
			if len(evalRow) != len(evalCols) {
				evalRow, evalCols = joined[offset:offset+n], table.Columns
			}
			v, err := evaluateExpression(c, evalRow, evalCols, expr, args)
			if err == nil && target != nil {
				// The joined row knows the value's type: a DOUBLE half
				// rounds to even, a DATE column of another table is its
				// number in a numeric column.
				v = c.doubleToIntegerColumn(expr, target, v, evalCols, evalRow, args)
				joinCtx := NewEvalContext(c, evalRow, evalCols, args)
				v = c.temporalToNumberColumn(expr, target, v, joinCtx)
				v = c.decimalTextColumn(expr, target, v, joinCtx)
				// A JSON extraction converts as in a single-table UPDATE:
				// 3156 for a number into a DATE (1292 was given).
				v = hexForColumn(expr, target, v)
			}
			return v, err
		}}})
	}
	var where query.Expression = &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
		joined, err := joinedFor(ev)
		return joined != nil, err
	}}
	if len(table.PrimaryKey) == 1 && len(joinedByRow) <= maxIndexedInSubqueryValues {
		pkIdx := table.GetColumnIndex(table.PrimaryKey[0])
		list := []query.Expression{&query.NullLiteral{}}
		for _, row := range joinedByRow {
			if pkIdx >= 0 {
				list = append(list, valueToExpr(row[offset+pkIdx]))
			}
		}
		where = &query.BinaryExpr{Left: &query.InExpr{Expr: &query.Identifier{Name: table.PrimaryKey[0]}, List: list},
			Operator: query.TokenAnd, Right: where}
	}
	single.Where = where
	return single
}

func (c *Catalog) deleteWithUsingLocked(ctx context.Context, stmt *query.DeleteStmt, args []interface{}) (int64, int64, error) {
	var singles []*query.DeleteStmt
	if !stmt.KeepFrom {
		single, err := c.joinedDeleteAsSingle(stmt, args)
		if err != nil {
			return 0, 0, err
		}
		if len(stmt.ExtraTargets) == 0 {
			return c.deleteLocked(ctx, single, args)
		}
		singles = append(singles, single)
	}
	// DELETE a, b FROM a JOIN b ... (and DELETE b FROM a, b ..., which
	// keeps a): every target's rows are found by the join before any of
	// them is deleted.
	for _, target := range stmt.ExtraTargets {
		ref := deleteTargetRef(stmt, target)
		if ref == nil {
			return 0, 0, fmt.Errorf("unknown table '%s' in MULTI DELETE", target)
		}
		extra := *stmt
		extra.Table, extra.Alias = ref.Name, ref.Alias
		extra.Returning = nil
		s, err := c.joinedDeleteFor(&extra, stmt, args)
		if err != nil {
			return 0, 0, err
		}
		singles = append(singles, s)
	}
	var total int64
	for _, s := range singles {
		_, n, err := c.deleteLocked(ctx, s, args)
		if err != nil {
			return 0, total, err
		}
		total += n
	}
	return 0, total, nil
}

// deleteTargetRef finds a DELETE target named by table or alias among the
// statement's joined tables.
func deleteTargetRef(stmt *query.DeleteStmt, name string) *query.TableRef {
	for _, ref := range stmt.Using {
		if ref != nil && ref.Subquery == nil && (strings.EqualFold(ref.Alias, name) || (ref.Alias == "" && strings.EqualFold(ref.Name, name))) {
			return ref
		}
	}
	return nil
}

// joinedDeleteAsSingle turns a multi-table DELETE (or one with a target
// alias) into a single-table DELETE of the rows its join finds. It used to
// delete those rows itself: it read them from the table tree, missing the
// transaction's own inserts and updates; deleted them there directly, so
// ROLLBACK did not bring them back; serialized only the first primary-key
// column, so composite keys deleted nothing; and the parser folded every
// ON condition into WHERE, so a LEFT JOIN deleted nothing that had no
// match (DELETE ... LEFT JOIN ... WHERE c.id IS NULL). The rows are now
// identified by their full values and the normal DELETE path removes
// them, with an IN list on a single-column primary key for its index.
func (c *Catalog) joinedDeleteAsSingle(stmt *query.DeleteStmt, args []interface{}) (*query.DeleteStmt, error) {
	return c.joinedDeleteFor(stmt, stmt, args)
}

// joinedDeleteFor is joinedDeleteAsSingle for the target target.Table /
// target.Alias, with the join of from (the FROM table and its joins).
func (c *Catalog) joinedDeleteFor(target, from *query.DeleteStmt, args []interface{}) (*query.DeleteStmt, error) {
	stmt := from
	targetTable, err := c.getTableLocked(target.Table)
	if err != nil {
		return nil, err
	}
	targetAlias := target.Table
	if target.Alias != "" {
		targetAlias = target.Alias
	}
	columns := make([]query.Expression, len(targetTable.Columns))
	for i, col := range targetTable.Columns {
		columns[i] = &query.QualifiedIdentifier{Table: targetAlias, Column: col.Name}
	}
	selectStmt := &query.SelectStmt{
		Columns: columns,
		From:    &query.TableRef{Name: stmt.Table, Alias: stmt.Alias},
		Where:   stmt.Where,
	}
	// The other tables: JOIN clauses as written (a LEFT JOIN must keep the
	// target rows without a match), comma-listed USING tables as cross
	// joins. In DELETE FROM t USING t ..., the USING t is the target.
	joined := map[*query.TableRef]*query.JoinClause{}
	for _, j := range stmt.Joins {
		joined[j.Table] = j
	}
	for _, usingTable := range stmt.Using {
		if j, ok := joined[usingTable]; ok {
			selectStmt.Joins = append(selectStmt.Joins, j)
			continue
		}
		if usingTable.Subquery == nil && strings.EqualFold(usingTable.Name, stmt.Table) &&
			strings.EqualFold(usingTable.Alias, stmt.Alias) {
			continue
		}
		selectStmt.Joins = append(selectStmt.Joins, &query.JoinClause{Type: query.TokenJoin, Table: usingTable})
	}
	_, rows, err := c.selectLocked(selectStmt, args)
	if err != nil {
		return nil, fmt.Errorf("failed to execute DELETE USING: %w", err)
	}
	targets := make(map[string]bool, len(rows))
	for _, row := range rows {
		targets[rowKeyForDedup(row)] = true
	}
	var where query.Expression = &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
		ctx, ok := ev.(*EvalContext)
		if !ok {
			return nil, fmt.Errorf("DELETE USING: unexpected evaluator %T", ev)
		}
		return targets[rowKeyForDedup(ctx.Row)], nil
	}}
	if len(targetTable.PrimaryKey) == 1 && len(rows) <= maxIndexedInSubqueryValues {
		pkIdx := targetTable.GetColumnIndex(targetTable.PrimaryKey[0])
		list := make([]query.Expression, 0, len(rows))
		for _, row := range rows {
			if pkIdx >= 0 && pkIdx < len(row) {
				list = append(list, valueToExpr(row[pkIdx]))
			}
		}
		if len(list) == 0 {
			list = append(list, &query.NullLiteral{})
		}
		where = &query.BinaryExpr{Left: &query.InExpr{Expr: &query.Identifier{Name: targetTable.PrimaryKey[0]}, List: list},
			Operator: query.TokenAnd, Right: where}
	}
	return &query.DeleteStmt{Table: target.Table, Where: where, Returning: target.Returning}, nil
}

// processUpdateRow processes a single row update from index lookup (valueData is raw bytes)

func (c *Catalog) processUpdateRow(ctx context.Context, table *TableDef, tree btree.TreeStore, treeName string, key []byte, valueData []byte,
	stmt *query.UpdateStmt, args []interface{}, setColumnIndices []int, entries *[]updateEntry, rowsAffected *int64, read *int, inRead func([]interface{}) bool) error {
	row, live, err := decodeLiveRow(valueData, len(table.Columns))
	if err != nil {
		return fmt.Errorf("update: failed to decode row in table %s: %w", table.Name, err)
	}
	if !live {
		return nil // Skip soft-deleted rows
	}
	if inRead == nil || inRead(row) {
		*read++
	}
	// Index may return superset of matching rows (e.g. composite index prefix match),
	// so always re-check WHERE clause to ensure correctness.
	if stmt.Where != nil {
		matched, err := evaluateWhere(c, row, table.Columns, stmt.Where, args)
		if err != nil {
			return fmt.Errorf("WHERE evaluation error: %w", err)
		}
		if !matched {
			return nil
		}
	}
	return c.processUpdateRowData(ctx, table, tree, treeName, key, row, stmt, args, setColumnIndices, entries, rowsAffected, *read)
}

// processUpdateRowData processes a single row update from scan path (row is already decoded)
func (c *Catalog) processUpdateRowData(ctx context.Context, table *TableDef, tree btree.TreeStore, treeName string, key []byte, row []interface{},
	stmt *query.UpdateStmt, args []interface{}, setColumnIndices []int, entries *[]updateEntry, rowsAffected *int64, readRow int) error {

	// Apply Row-Level Security check for UPDATE
	if allowed, rlsErr := c.checkRowAccessLocked(ctx, stmt.Table, table.Columns, row, security.PolicyUpdate); rlsErr != nil || !allowed {
		return nil
	}

	// Make a copy of the row to update
	updatedRow := make([]interface{}, len(row))
	copy(updatedRow, row)

	// Update fields - use pre-calculated column indices. MySQL assigns a
	// single-table UPDATE's SET items left to right, each reading the
	// values assigned before it (SET a = a + 1, b = a: b gets the new a).
	evalRow := sequentialSetRow(stmt, row, updatedRow)
	setWarningColumns(stmt, table, updateSetColumns(stmt))
	// Warnings name the row by the rows the scan read (readRow), as
	// MySQL's do, or by the rows matched.
	warnRow := len(*entries) + 1
	if readRow > 0 && len(stmt.OrderBy) == 0 {
		warnRow = readRow
	}
	setWarningRow(warnRow) // so do the SET values' conversions
	for i, setClause := range stmt.Set {
		colIdx := setColumnIndices[i]
		if colIdx >= 0 {
			newVal, err := evaluateExpression(c, evalRow, table.Columns, setClause.Value, args)
			if err == nil {
				newVal = c.doubleToIntegerColumn(setClause.Value, &table.Columns[colIdx], newVal, table.Columns, evalRow, args)
				setCtx := NewEvalContext(c, evalRow, table.Columns, args)
				newVal = c.temporalToNumberColumn(setClause.Value, &table.Columns[colIdx], newVal, setCtx)
				newVal = c.decimalTextColumn(setClause.Value, &table.Columns[colIdx], newVal, setCtx)
			}
			if err != nil {
				return fmt.Errorf("failed to evaluate SET expression for column '%s': %w", setClause.Column, err)
			}
			updatedRow[colIdx] = hexForColumn(setClause.Value, &table.Columns[colIdx], newVal)
		}
	}
	if err := applyOnUpdateColumns(table.Columns, row, updatedRow, setColumnIndices); err != nil {
		return err
	}
	if allowed, rlsErr := c.checkRowCheckLocked(ctx, stmt.Table, table.Columns, updatedRow, security.PolicyUpdate); rlsErr != nil {
		return fmt.Errorf("RLS WITH CHECK failed for UPDATE: %w", rlsErr)
	} else if !allowed {
		return nil
	}

	// Check UNIQUE constraints before updating. *entries holds the rows already
	// staged by this statement so two rows driven to the same unique value within
	// one statement are rejected instead of silently committing a duplicate.
	if err := c.selfReferentialUpdateRefused(table, row, updatedRow); err != nil {
		return err
	}

	for i, col := range table.Columns {
		if col.Unique && updatedRow[i] != nil {
			conflict, err := c.hasUpdateUniqueConflict(tree, table, i, updatedRow[i], string(key), nil, *entries)
			if err != nil {
				return err
			}
			if conflict {
				return duplicateColumnError(table.Name, col.Name, updatedRow[i])
			}
		}
	}

	// Check UNIQUE INDEX constraints before updating
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName == stmt.Table && idxDef.Unique && len(idxDef.Columns) > 0 {
			newIdxKey, newOk := buildCompositeIndexKey(table, idxDef, updatedRow)
			if !newOk {
				continue
			}
			oldIdxKey, _ := buildCompositeIndexKey(table, idxDef, row)
			if newIdxKey == oldIdxKey {
				continue // Value unchanged, no conflict possible
			}
			if idxTree, exists := c.indexTrees[idxName]; exists {
				if holder, err := idxTree.Get([]byte(newIdxKey)); err == nil &&
					!c.uniqueHolderUpdated(table, tree, holder, nil, stmt.Where, args) {
					return duplicateIndexRowError(table, idxDef, idxName, newIdxKey, updatedRow)
				}
			}
		}
	}

	// Check NOT NULL + CHECK constraints before updating. The FK check
	// below uses the ForeignKeyEnforcer (which can short-circuit on
	// unchanged columns), so we use the non-FK variant here. A BEFORE
	// UPDATE trigger runs first (runBeforeUpdateTriggers validates).
	if !c.hasBeforeTriggerLocked(table.Name, "UPDATE") {
		setWarningRow(warnRow) // conversions name the row, as MySQL's do
		err := c.validateUpdatedRowNonFKConstraints(table, updatedRow, row, updateSetColumns(stmt), args)
		setWarningRow(0)
		if err != nil {
			return err
		}
	}

	// Check FOREIGN KEY constraints on updated columns
	fke := NewForeignKeyEnforcer(c)
	for _, fk := range c.enforcedForeignKeys(table) {
		if !foreignKeyColumnsChanged(table, fk, row, updatedRow) {
			continue
		}
		fkValues, skip := foreignKeyValuesForRow(table, fk, updatedRow)
		if skip {
			continue
		}
		found := selfUpdatedRowSatisfiesForeignKey(table, fk, updatedRow, fkValues)
		if !found {
			var err error
			found, err = fke.referencedRowExists(fk.ReferencedTable, fk.ReferencedColumns, fkValues)
			if err != nil {
				return fmt.Errorf("FOREIGN KEY constraint failed: failed to decode referenced row in table %s: %w", fk.ReferencedTable, err)
			}
		}
		if !found {
			return childForeignKeyError(table, fk, fmt.Sprintf("FOREIGN KEY constraint failed: key %v not found in referenced table %s", fkValues, fk.ReferencedTable))
		}
	}

	*entries = append(*entries, updateEntry{
		key:      key,
		oldRow:   row,
		newRow:   updatedRow,
		treeName: treeName,
	})
	*rowsAffected++
	return nil
}

func (c *Catalog) UpdateRow(tableName string, pkValue interface{}, row map[string]interface{}) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.updateRowLocked(tableName, pkValue, row)
}

// selfReferentialUpdateRefused is MySQL's 1451 for an UPDATE changing the
// referenced key of a row that references itself through a foreign key
// with ON UPDATE CASCADE or SET NULL: InnoDB never cascades an update into
// the table being updated, it acts as RESTRICT. Such a row's reference
// used to be rewritten to the new key.
func (c *Catalog) selfReferentialUpdateRefused(table *TableDef, oldRow, newRow []interface{}) error {
	if table == nil || c.foreignKeyChecksOff() {
		return nil
	}
	for _, fk := range table.ForeignKeys {
		if (fk.OnUpdate != "CASCADE" && fk.OnUpdate != "SET NULL") || fk.ReferencedTable != table.Name {
			continue
		}
		refColumns := referencedColumnsForTable(table, fk)
		if len(refColumns) != len(fk.Columns) || sameColumnList(refColumns, fk.Columns) {
			continue
		}
		oldRefValues, ok := rowColumnValues(table, oldRow, refColumns)
		if !ok || valuesContainNil(oldRefValues) {
			continue
		}
		newRefValues, ok := rowColumnValues(table, newRow, refColumns)
		if !ok || valuesSliceCompareEqual(oldRefValues, newRefValues) {
			continue
		}
		oldLocalValues, ok := rowColumnValues(table, oldRow, fk.Columns)
		if ok && valuesSliceCompareEqual(oldLocalValues, oldRefValues) {
			return c.parentForeignKeyError(table.Name, fk)
		}
	}
	return nil
}

// sameColumnList reports two column lists naming the same columns in
// order: a key whose columns reference themselves (code REFERENCES
// t(code)), where every row is its own parent. MySQL cannot create such a
// key (6125); the engine accepts it, and its update "cascade" changes
// nothing, so it is not refused as a self-referential cascade.
func sameColumnList(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(a[i], b[i]) {
			return false
		}
	}
	return true
}

func selfUpdatedRowSatisfiesForeignKey(table *TableDef, fk ForeignKeyDef, row []interface{}, fkValues []interface{}) bool {
	if table == nil || fk.ReferencedTable != table.Name {
		return false
	}
	refColumns := referencedColumnsForTable(table, fk)
	refValues, ok := rowColumnValues(table, row, refColumns)
	return ok && valuesSliceCompareEqual(refValues, fkValues)
}

func rowColumnValues(table *TableDef, row []interface{}, columns []string) ([]interface{}, bool) {
	if len(columns) == 0 {
		return nil, false
	}
	values := make([]interface{}, len(columns))
	for i, colName := range columns {
		colIdx := table.GetColumnIndex(colName)
		if colIdx < 0 || colIdx >= len(row) {
			return nil, false
		}
		values[i] = row[colIdx]
	}
	return values, true
}

func valuesContainNil(values []interface{}) bool {
	for _, value := range values {
		if value == nil {
			return true
		}
	}
	return false
}

func valuesSliceCompareEqual(left, right []interface{}) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if compareValues(left[i], right[i]) != 0 {
			return false
		}
	}
	return true
}

// updateRowLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) updateRowLocked(tableName string, pkValue interface{}, row map[string]interface{}) error {
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return err
	}

	tree, exists := c.tableTrees[tableName]
	if !exists {
		return fmt.Errorf("table %s has no data", tableName)
	}

	// Serialize the primary key using the same format as Insert
	key := c.serializePK(pkValue, tree)

	// Convert row map to values slice
	values := make([]interface{}, len(table.Columns))
	for i, col := range table.Columns {
		if val, exists := row[col.Name]; exists {
			values[i] = val
		} else {
			values[i] = nil
		}
	}

	// Encode the row (Insert uses json.Marshal, so use same format for consistency)
	data, err := json.Marshal(values)
	if err != nil {
		return err
	}

	// Update in BTree
	return tree.Put(key, data)
}

// applyUpdateEntries applies collected update entries: re-encodes rows, handles
// PK changes, enforces FK constraints, logs to WAL, updates indexes, and records
// undo log entries.
func (c *Catalog) applyUpdateEntries(ctx context.Context, table *TableDef, stmt *query.UpdateStmt, entries []updateEntry, ts *catalogTxnState, txnActive bool, after func(*updateEntry) error) error {
	if err := StrictConversionError(); err != nil {
		return err // its WHERE or SET met a conversion strict mode refuses
	}
	entries, err := c.updatePartitionTargets(table, stmt, entries)
	if err != nil {
		return err
	}
	pkColIdx := -1
	if len(table.PrimaryKey) > 0 {
		pkColIdx = table.GetColumnIndex(table.PrimaryKey[0])
	}
	fke := NewForeignKeyEnforcer(c)
	untrackReferenceRows := fke.trackUpdatingReferenceRows(stmt.Table, entries)
	defer untrackReferenceRows()
	appliedEntries := make([]updateEntry, 0, len(entries))
	undoStart := 0
	if txnActive {
		undoStart = len(c.getCurrentTxnUndoLog())
	}
	rollbackApplied := func(cause error, current *updateEntry) error {
		if txnActive {
			undoEnd := len(c.getCurrentTxnUndoLog()) - 1
			if undoEnd >= undoStart {
				if rbErr := c.replayUndoLog(undoEnd, undoStart, "statement rollback"); rbErr != nil {
					c.truncateUndoLog(undoStart)
					return fmt.Errorf("%w; rollback failed: %v", cause, rbErr)
				}
			}
			c.truncateUndoLog(undoStart)
		}
		toRollback := appliedEntries
		if txnActive {
			toRollback = nil
		}
		if current != nil {
			toRollback = append(append([]updateEntry{}, toRollback...), *current)
		}
		if len(toRollback) == 0 {
			if rbErr := fke.rollbackAppliedUpdates(); rbErr != nil {
				return fmt.Errorf("%w; rollback failed: %v", cause, rbErr)
			}
			return cause
		}
		if rbErr := c.rollbackAppliedUpdateEntries(table, stmt.Table, toRollback); rbErr != nil {
			return fmt.Errorf("%w; rollback failed: %v", cause, rbErr)
		}
		if rbErr := fke.rollbackAppliedUpdates(); rbErr != nil {
			return fmt.Errorf("%w; rollback failed: %v", cause, rbErr)
		}
		return cause
	}

	for i := range entries {
		entry := &entries[i]
		oldKey := entry.key

		// Re-encode row with new timestamp
		newValueData, err := encodeVersionedRow(entry.newRow, nil)
		if err != nil {
			return rollbackApplied(fmt.Errorf("failed to encode updated row: %w", err), nil)
		}

		// Get the tree for this entry
		updateTree, exists := c.tableTrees[entry.treeName]
		if !exists {
			return rollbackApplied(fmt.Errorf("partition tree %s not found", entry.treeName), nil)
		}

		// Check if PRIMARY KEY was changed. Detection must cover EVERY PK
		// column — a composite key (a,b) moves when either component changes —
		// and the new key is the composite key of the new row (buildCompositePK,
		// the INSERT path's recipe). For single-column PKs buildCompositePK
		// returns the lone part unmodified, so on-disk keys are byte-identical
		// to the legacy derivation.
		newKey := oldKey
		pkChanged := false
		for _, pkCol := range table.PrimaryKey {
			pkIdx := table.GetColumnIndex(pkCol)
			if pkIdx < 0 || pkIdx >= len(entry.newRow) || pkIdx >= len(entry.oldRow) {
				continue
			}
			if compareValues(entry.oldRow[pkIdx], entry.newRow[pkIdx]) != 0 {
				pkChanged = true
				break
			}
		}
		if pkChanged {
			newKeyStr, ok := buildCompositePK(table, entry.newRow)
			if !ok {
				return rollbackApplied(fmt.Errorf("PRIMARY KEY constraint failed: primary key value is NULL"), nil)
			}
			// Matches the insert path's component formats: fractional float
			// PKs keep the "F:"-tagged exact key (formatFloatKey via
			// formatKeyComponent) instead of truncating to the integer key.
			newKey = []byte(newKeyStr)
		}
		// A partitioned table's row moves to the partition its new values
		// route to (bufferUpdateEntry does the same on the buffered path).
		entry.targetTree = ""
		checkTree := updateTree
		if table.Partition != nil {
			v, perr := c.partitionValue(table, entry.newRow)
			if perr != nil {
				return rollbackApplied(perr, nil)
			}
			target, perr := table.partitionForValue(v)
			if perr != nil {
				return rollbackApplied(perr, nil)
			}
			if target != entry.treeName {
				entry.targetTree = target
				pkChanged = true
				if k, fresh := movedRowKey(table); fresh {
					newKey = []byte(k)
				}
				if tt := c.tableTrees[target]; tt != nil {
					checkTree = tt
				}
			}
		}
		if pkChanged {
			// A deleted row's tombstone does not hold the key: moving a row
			// onto a key deleted before failed as a duplicate.
			if existingData, err := checkTree.Get(newKey); err == nil && existingData != nil && storedRowLive(existingData, len(table.Columns)) {
				return rollbackApplied(duplicatePrimaryKeyError(table.Name, newKey), nil)
			}
		}

		// Enforce foreign key ON UPDATE actions for any referenced column, not
		// only primary-key columns.
		cascaded := len(fke.appliedUpdates)
		if fkErr := fke.OnUpdateRow(ctx, stmt.Table, entry.oldRow, entry.newRow); fkErr != nil {
			return rollbackApplied(fmt.Errorf("foreign key constraint: %w", fkErr), nil)
		}
		// A cascade can reach the row being updated (a self-referencing
		// key): the row then no longer holds entry.oldRow, and removing
		// the old index entries failed with "key not found" (ON UPDATE
		// CASCADE of a self-referencing UNIQUE column always failed). The
		// update applies over the row as the cascade left it.
		if len(fke.appliedUpdates) > cascaded {
			if cur, gerr := updateTree.Get(oldKey); gerr == nil {
				if row, live, derr := decodeLiveRow(cur, len(table.Columns)); derr == nil && live {
					entry.oldRow = row
				}
			}
		}

		idxChanges, directErr := c.applyUpdateEntryDirect(
			table, stmt, entry, oldKey, newKey, pkChanged, pkColIdx, ts, txnActive, newValueData,
		)
		if directErr != nil {
			return rollbackApplied(directErr, entry)
		}

		// Record undo log entry for rollback
		if txnActive {
			oldValueData, marshalErr := json.Marshal(entry.oldRow)
			if marshalErr != nil {
				return rollbackApplied(fmt.Errorf("failed to encode undo log for row: %w", marshalErr), entry)
			}
			keyCopy := make([]byte, len(oldKey))
			copy(keyCopy, oldKey)
			// If the UPDATE changed the primary key, the row was moved to newKey
			// in the B-tree (old key deleted, new key written). Record newKey so
			// txn rollback can delete the orphaned new-key row before restoring
			// the old-key row; otherwise rollback leaves a duplicate.
			var newKeyCopy []byte
			if pkChanged && (string(oldKey) != string(newKey) || entry.targetTree != "") {
				newKeyCopy = make([]byte, len(newKey))
				copy(newKeyCopy, newKey)
			}
			ue := undoEntry{
				action:       undoUpdate,
				tableName:    stmt.Table,
				key:          keyCopy,
				oldValue:     oldValueData,
				newKey:       newKeyCopy,
				indexChanges: idxChanges,
			}
			if table.Partition != nil {
				// The row's partition trees: the old one gets the row back,
				// the one it moved to loses it.
				ue.tableTree = c.tableTrees[entry.treeName]
				if entry.targetTree != "" {
					ue.newKeyTree = c.tableTrees[entry.targetTree]
				}
			}
			c.appendUndoEntry(ue)
		}
		appliedEntries = append(appliedEntries, *entry)
		if after != nil {
			if err := after(entry); err != nil {
				return rollbackApplied(err, nil)
			}
		}
	}
	return nil
}

// applyUpdateEntryDirect is the per-row extraction of the legacy direct
// update path. The caller has already computed the B-tree tree, detected
// a PK change (if any), and produced the encoded new value. This helper
// owns: WAL append, B-tree mutation, secondary-index update with
// rollback-on-failure, and vector-index update.
//
// The trickiest concern is the secondary-index update: each index must
// be deleted from the old position and inserted at the new position,
// with a UNIQUE check on the new key for unique indexes. The helper
// builds the idxChanges slice that the caller records in the undo
// log entry, since undo-log recording is per-row and belongs at the
// caller level. Errors from any of these sub-steps propagate up so
// the caller's rollbackApplied closure can replay the undo log and
// undo the FK tracker.
//
// Returns:
//   - idxChanges: the per-index undo entries for this row, suitable
//     for the undoLog.indexChanges field.
//   - err: any unrecoverable error. Caller breaks the loop and rolls
//     back the statement.
func (c *Catalog) applyUpdateEntryDirect(
	table *TableDef,
	stmt *query.UpdateStmt,
	entry *updateEntry,
	oldKey, newKey []byte,
	pkChanged bool,
	pkColIdx int,
	ts *catalogTxnState,
	txnActive bool,
	newValueData []byte,
) ([]indexUndoEntry, error) {
	// Log to WAL before applying change.
	if c.wal != nil && txnActive {
		if pkChanged {
			deleteData, err := encodeLogicalWALData(entry.treeName, oldKey, nil)
			if err != nil {
				return nil, err
			}
			deleteRecord := &storage.WALRecord{
				TxnID: ts.txnID,
				Type:  storage.WALDelete,
				Data:  deleteData,
			}
			if err := c.appendDirectWAL(ts, deleteRecord); err != nil {
				return nil, err
			}
			insertTree := entry.treeName
			if entry.targetTree != "" {
				insertTree = entry.targetTree
			}
			walData, err := encodeLogicalWALData(insertTree, newKey, newValueData)
			if err != nil {
				return nil, err
			}
			insertRecord := &storage.WALRecord{
				TxnID: ts.txnID,
				Type:  storage.WALInsert,
				Data:  walData,
			}
			if err := c.appendDirectWAL(ts, insertRecord); err != nil {
				return nil, err
			}
		} else {
			walData, err := encodeLogicalWALData(entry.treeName, oldKey, newValueData)
			if err != nil {
				return nil, err
			}
			record := &storage.WALRecord{
				TxnID: ts.txnID,
				Type:  storage.WALUpdate,
				Data:  walData,
			}
			if err := c.appendDirectWAL(ts, record); err != nil {
				return nil, err
			}
		}
	}

	// B-tree mutation: delete + put on PK change, plain put otherwise.
	updateTree, exists := c.tableTrees[entry.treeName]
	if !exists {
		return nil, fmt.Errorf("partition tree %s not found", entry.treeName)
	}
	if pkChanged {
		if err := updateTree.Delete(oldKey); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return nil, fmt.Errorf("failed to delete old row key during update: %w", err)
		}
		putTree := updateTree
		if entry.targetTree != "" {
			if putTree = c.tableTrees[entry.targetTree]; putTree == nil {
				return nil, fmt.Errorf("partition tree %s not found", entry.targetTree)
			}
		}
		if err := putTree.Put(newKey, newValueData); err != nil {
			return nil, fmt.Errorf("failed to update row with new key: %w", err)
		}
		// Keep the auto-increment sequence at least as large as the
		// new PK so future INSERTs that don't supply a PK value don't
		// collide with the one we just used.
		if pkColIdx >= 0 && pkColIdx < len(entry.newRow) {
			if pkVal, ok := exactIntegerValue(entry.newRow[pkColIdx]); ok {
				if pkVal > atomic.LoadInt64(&table.AutoIncSeq) {
					atomic.StoreInt64(&table.AutoIncSeq, pkVal)
				}
			}
		}
	} else {
		if err := updateTree.Put(oldKey, newValueData); err != nil {
			return nil, fmt.Errorf("failed to update row: %w", err)
		}
	}

	// Update indexes: remove old entries and add new ones, track for undo.
	var idxChanges []indexUndoEntry
	for idxName, idxTree := range c.indexTrees {
		idxDef := c.indexes[idxName]
		if idxDef.TableName != stmt.Table || len(idxDef.Columns) == 0 {
			continue
		}
		oldIndexKey, oldOk := buildCompositeIndexKey(table, idxDef, entry.oldRow)
		newIndexKey, newOk := buildCompositeIndexKey(table, idxDef, entry.newRow)
		if oldOk == newOk && oldIndexKey == newIndexKey && bytes.Equal(newKey, entry.key) {
			continue // the entry stays as it is (bufferUpdateEntry does the same)
		}
		if oldOk {
			var idxStorageKey []byte
			if idxDef.Unique {
				idxStorageKey = []byte(oldIndexKey)
			} else {
				idxStorageKey = []byte(oldIndexKey + "\x00" + string(entry.key))
			}
			oldIdxVal, getErr := idxTree.Get(idxStorageKey)
			if err := idxTree.Delete(idxStorageKey); err != nil {
				return nil, fmt.Errorf("failed to delete from index %s: %w", idxName, err)
			}
			if txnActive && getErr == nil {
				idxChanges = append(idxChanges, indexUndoEntry{
					indexName: idxName,
					key:       idxStorageKey,
					oldValue:  oldIdxVal,
					wasAdded:  false,
				})
			}
		}
		if newOk {
			var idxStorageKey []byte
			if idxDef.Unique {
				idxStorageKey = []byte(newIndexKey)
				if newIndexKey != oldIndexKey {
					if _, err := idxTree.Get(idxStorageKey); err == nil {
						return nil, duplicateIndexRowError(table, idxDef, idxName, newIndexKey, entry.newRow)
					}
				}
			} else {
				idxStorageKey = []byte(newIndexKey + "\x00" + string(newKey))
			}
			if err := idxTree.Put(idxStorageKey, newKey); err != nil {
				return nil, fmt.Errorf("failed to update index %s: %w", idxName, err)
			}
			if txnActive {
				idxChanges = append(idxChanges, indexUndoEntry{
					indexName: idxName,
					key:       idxStorageKey,
					wasAdded:  true,
				})
			}
		}
	}

	// Update vector indexes. Vector-index errors propagate so the
	// caller can roll back the FK tracker.
	// Vector keys are the row's B-tree key: a PK-changing update must move
	// the HNSW entry to the new key (remove the old-key entry, index the
	// row under its new key), or vector searches return the dangling old
	// key and the updated row vanishes from vector results.
	if pkChanged {
		if err := c.updateVectorIndexesForDelete(stmt.Table, string(oldKey)); err != nil {
			return nil, err
		}
		if err := c.updateVectorIndexesForUpdate(stmt.Table, entry.newRow, string(newKey)); err != nil {
			return nil, err
		}
	} else if err := c.updateVectorIndexesForUpdate(stmt.Table, entry.newRow, string(entry.key)); err != nil {
		return nil, err
	}

	return idxChanges, nil
}

// restoreVectorIndexesForUpdate re-adds the OLD row's vector entries for
// rolled-back updates. applyUpdateEntryDirect rewrites the row key's HNSW
// entries immediately (delete + insert with the NEW vector), so a statement
// rollback must rewrite them back with the pre-update vectors or live rows
// keep stale vector content (vector searches return rolled-back values).
func (c *Catalog) restoreVectorIndexesForUpdate(table *TableDef, tableName string, entries []updateEntry) error {
	if table == nil || !c.hasVectorIndexesForTable(tableName) {
		return nil
	}
	var firstErr error
	for i := range entries {
		entry := &entries[i]
		for _, vi := range c.vectorIndexes {
			if vi.TableName != tableName || vi.HNSW == nil {
				continue
			}
			colIdx := table.GetColumnIndex(vi.ColumnName)
			if colIdx == -1 {
				continue
			}
			// The apply path left the key in the HNSW graph holding the NEW
			// vector; remove it before re-adding the OLD vector. Delete is
			// missing-key tolerant, so entries whose vector was never
			// rewritten are unaffected.
			if err := vi.HNSW.Delete(string(entry.key)); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("failed to remove rolled-back vector %s for row %s: %w", vi.Name, entry.key, err)
			}
			// A PK-changing update moved the row to a new tree key and the
			// apply left the HNSW entry at that new key; remove it too or
			// the rollback leaves a dangling new-key entry behind the
			// restored original. Only the statement-rollback caller passes
			// newRow — the txn undo appliers construct key+oldRow entries
			// and remove the new key themselves.
			if entry.newRow != nil {
				if newTreeKey, ok := buildCompositePK(table, entry.newRow); ok && newTreeKey != string(entry.key) {
					if err := vi.HNSW.Delete(newTreeKey); err != nil && firstErr == nil {
						firstErr = fmt.Errorf("failed to remove rolled-back vector %s for row %s at new key: %w", vi.Name, newTreeKey, err)
					}
				}
			}
			if err := c.indexRowForVector(vi, entry.oldRow, string(entry.key), colIdx); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("failed to restore vector index %s for row %s: %w", vi.Name, entry.key, err)
			}
			if err := c.storeVectorIndexDef(vi); err != nil && firstErr == nil {
				firstErr = fmt.Errorf("failed to persist vector index %s after restore: %w", vi.Name, err)
			}
		}
	}
	return firstErr
}

func (c *Catalog) rollbackAppliedUpdateEntries(table *TableDef, tableName string, entries []updateEntry) error {
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		updateTree, exists := c.tableTrees[entry.treeName]
		if !exists {
			return fmt.Errorf("partition tree %s not found", entry.treeName)
		}

		if entry.targetTree != "" {
			// The row moved to another partition: take it out of there.
			newKey, ok := buildCompositePK(table, entry.newRow)
			if !ok {
				newKey = string(entry.key)
			}
			if tt := c.tableTrees[entry.targetTree]; tt != nil {
				if err := tt.Delete([]byte(newKey)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
					return fmt.Errorf("delete moved row %s: %w", newKey, err)
				}
			}
		} else if newKey, ok := buildCompositePK(table, entry.newRow); ok && newKey != string(entry.key) {
			if err := updateTree.Delete([]byte(newKey)); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
				return fmt.Errorf("delete updated key %s: %w", newKey, err)
			}
		}

		oldValueData, err := encodeVersionedRow(entry.oldRow, nil)
		if err != nil {
			return fmt.Errorf("encode old row: %w", err)
		}
		if err := updateTree.Put(entry.key, oldValueData); err != nil {
			return fmt.Errorf("restore row: %w", err)
		}
	}

	// The apply path rewrote rolled-back rows' vector entries immediately
	// (applyUpdateEntryDirect); restore them with the OLD vectors or live
	// rows keep stale vector content.
	if err := c.restoreVectorIndexesForUpdate(table, tableName, entries); err != nil {
		return err
	}

	return c.rebuildTableIndexesLocked(tableName)
}

// applyOnUpdateColumns sets the columns declared ON UPDATE <expr> (MySQL's
// ON UPDATE CURRENT_TIMESTAMP) to their expression when the UPDATE changed
// the row and did not assign the column itself, as MySQL does: an UPDATE
// that leaves every value as it was keeps the old timestamp.
func applyOnUpdateColumns(columns []ColumnDef, oldRow, newRow []interface{}, setColumnIndices []int) error {
	var onUpdate []int
	for i := range columns {
		if columns[i].onUpdateExpr != nil && i < len(newRow) {
			onUpdate = append(onUpdate, i)
		}
	}
	if len(onUpdate) == 0 {
		return nil
	}
	changed := false
	for i := range newRow {
		if i >= len(oldRow) {
			break
		}
		a, b := oldRow[i], newRow[i]
		if (a == nil) != (b == nil) || (a != nil && compareValues(a, b) != 0) {
			changed = true
			break
		}
	}
	if !changed {
		return nil
	}
	for _, i := range onUpdate {
		assigned := false
		for _, idx := range setColumnIndices {
			if idx == i {
				assigned = true
				break
			}
		}
		if assigned {
			continue
		}
		val, err := EvalExpression(columns[i].onUpdateExpr, nil)
		if err != nil {
			return fmt.Errorf("failed to evaluate ON UPDATE for column '%s': %w", columns[i].Name, err)
		}
		newRow[i] = val
	}
	return nil
}

// rekeyedPrimaryKey returns the row's new primary key when the update changes
// any primary-key column.
func rekeyedPrimaryKey(table *TableDef, entry *updateEntry) (string, bool) {
	for _, pkCol := range table.PrimaryKey {
		pkIdx := table.GetColumnIndex(pkCol)
		if pkIdx < 0 || pkIdx >= len(entry.newRow) || pkIdx >= len(entry.oldRow) {
			continue
		}
		if compareValues(entry.oldRow[pkIdx], entry.newRow[pkIdx]) != 0 {
			return buildCompositePK(table, entry.newRow)
		}
	}
	return "", false
}

// bufferUpdateEntry is the per-row extraction of the buffered update path.
// The caller handles FK enforcement; this helper owns: row encoding,
// secondary-index update key building, pending-write recording, and
// managerTxn write tracking.
//
// Unlike applyUpdateEntryDirect (which writes B-tree + WAL immediately),
// buffered mode records the mutations in ts.pendingWrites for commit-time
// application. Errors from UNIQUE constraint checks propagate to the caller
// so the pending-write slice can be truncated.
func (c *Catalog) bufferUpdateEntry(table *TableDef, stmt *query.UpdateStmt, entry *updateEntry, ts *catalogTxnState) ([]byte, []PendingIndexUpdate, error) {
	newValueData, err := encodeVersionedRow(entry.newRow, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to encode updated row: %w", err)
	}

	// The new index entries must point at the row's key after the update:
	// for a PK change (deferred rekey, below) that is the new key. They
	// used to point at the old key, which the rekey tombstones, so after
	// COMMIT the row was missing from every secondary index (index lookups
	// silently skipped it; disk databases run each autocommit UPDATE this
	// way).
	newRowKey := string(entry.key)
	if k, changed := rekeyedPrimaryKey(table, entry); changed {
		newRowKey = k
	}
	// A keyless row moving to another partition takes a new row id.
	movedKey := ""
	if len(table.PrimaryKey) == 0 && table.Partition != nil {
		if v, err := c.partitionValue(table, entry.newRow); err == nil {
			if name, err := table.partitionForValue(v); err == nil && name != entry.treeName {
				if k, fresh := movedRowKey(table); fresh {
					movedKey, newRowKey = k, k
				}
			}
		}
	}

	var idxUpdates []PendingIndexUpdate
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName != stmt.Table || len(idxDef.Columns) == 0 {
			continue
		}
		oldIndexKey, oldOk := buildCompositeIndexKey(table, idxDef, entry.oldRow)
		newIndexKey, newOk := buildCompositeIndexKey(table, idxDef, entry.newRow)
		if oldOk == newOk && oldIndexKey == newIndexKey && newRowKey == string(entry.key) {
			// The row's entry stays as it is: its delete and insert would
			// cancel, and buffering them cost an UPDATE of an unindexed
			// column two index writes per row per index (spilled, sorted
			// and applied at COMMIT). InnoDB leaves such an index alone too.
			continue
		}

		if oldOk && oldIndexKey != "" {
			var oldIdxStorageKey []byte
			if idxDef.Unique {
				oldIdxStorageKey = []byte(oldIndexKey)
			} else {
				oldIdxStorageKey = []byte(oldIndexKey + "\x00" + string(entry.key))
			}
			idxUpdates = append(idxUpdates, PendingIndexUpdate{
				IndexName: idxName,
				Key:       string(oldIdxStorageKey),
				IsDelete:  true,
				Unique:    idxDef.Unique,
			})
		}

		if newOk && newIndexKey != "" {
			if idxDef.Unique && newIndexKey != oldIndexKey {
				if idxTree, exists := c.indexTrees[idxName]; exists {
					// Net pending effect (last op wins): a pending delete frees
					// the slot for reuse, mirroring the INSERT-path checks, so
					// a row of this statement may take a value an earlier row
					// of it gave up (UPDATE ... SET pos = pos + 1 ORDER BY pos
					// DESC).
					switch state := c.indexKeyPendingState(idxName, newIndexKey); {
					case state > 0:
						// The written value, as for a committed holder: a
						// case-insensitive key reported the holder's spelling.
						return nil, nil, duplicateIndexRowError(table, idxDef, idxName, newIndexKey, entry.newRow)
					case state == 0:
						if _, err := idxTree.Get([]byte(newIndexKey)); err == nil {
							return nil, nil, duplicateIndexRowError(table, idxDef, idxName, newIndexKey, entry.newRow)
						}
					}
				}
			}
			var newIdxStorageKey []byte
			if idxDef.Unique {
				newIdxStorageKey = []byte(newIndexKey)
			} else {
				newIdxStorageKey = []byte(newIndexKey + "\x00" + newRowKey)
			}
			idxUpdates = append(idxUpdates, PendingIndexUpdate{
				IndexName: idxName,
				Key:       string(newIdxStorageKey),
				Value:     []byte(newRowKey),
				Unique:    idxDef.Unique,
			})
		}
	}

	// Phase 2 + composite extension (refactor.md §1.16): a PK change rekeys
	// the row. Buffer it as a deferred rekey — the new-key live write plus an
	// old-key soft-delete tombstone, both applied at commit — so the old key
	// stays visible to concurrent readers until COMMIT. The tombstone rides
	// the same machinery as buffered DELETEs (overlay filtering in-txn, commit
	// soft delete, vector search filtering by DeletedAt); a fresh RowVersion
	// with DeletedAt set is sufficient. Detection covers EVERY PK column (a
	// composite key (a,b) moves when either component changes), and the new
	// key is the composite key of the new row (buildCompositePK — the INSERT
	// path's recipe; byte-identical to the legacy form for single-column PKs).
	// A partitioned table's row moves to the partition its new values
	// route to, as in MySQL (a later DROP PARTITION of the old one must
	// not take it): the old tree gets a tombstone, the target the row.
	targetTree := entry.treeName
	if table.Partition != nil {
		if v, err := c.partitionValue(table, entry.newRow); err == nil {
			name, err := table.partitionForValue(v)
			if err != nil {
				return nil, nil, err
			}
			targetTree = name
		}
	}
	partitionMoved := targetTree != entry.treeName
	if len(table.PrimaryKey) > 0 || partitionMoved {
		pkChanged := partitionMoved
		for _, pkCol := range table.PrimaryKey {
			pkIdx := table.GetColumnIndex(pkCol)
			if pkIdx < 0 || pkIdx >= len(entry.newRow) || pkIdx >= len(entry.oldRow) {
				continue
			}
			if compareValues(entry.oldRow[pkIdx], entry.newRow[pkIdx]) != 0 {
				pkChanged = true
				break
			}
		}
		if pkChanged {
			newKeyStr, ok := string(entry.key), true
			if len(table.PrimaryKey) > 0 {
				newKeyStr, ok = buildCompositePK(table, entry.newRow)
			} else if movedKey != "" && partitionMoved {
				newKeyStr = movedKey
			}
			if !ok {
				return nil, nil, fmt.Errorf("PRIMARY KEY constraint failed: primary key value is NULL")
			}
			// The new key must be free: not live in the committed tree and
			// not live-pending (keyInPendingWrites ignores tombstones).
			// Callers hold c.mu; read-locking it again here deadlocked the
			// catalog once a DDL statement queued for the write lock.
			// The transaction's own buffered write of the key decides (its
			// DELETE frees a committed row's key); otherwise the committed
			// row does, where a tombstone (a row deleted before) does not
			// hold the key.
			pendingExists, pendingLive := c.pendingKeyState(targetTree, newKeyStr, len(table.Columns))
			if pendingLive {
				return nil, nil, duplicatePrimaryKeyError(table.Name, newKeyStr)
			}
			if tree, treeExists := c.tableTrees[targetTree]; treeExists && !pendingExists {
				if existing, gerr := tree.Get([]byte(newKeyStr)); gerr == nil && existing != nil && storedRowLive(existing, len(table.Columns)) {
					return nil, nil, duplicatePrimaryKeyError(table.Name, newKeyStr)
				}
			}
			// Keep the auto-increment sequence ahead of the new PK values.
			for _, pkCol := range table.PrimaryKey {
				pkIdx := table.GetColumnIndex(pkCol)
				if pkIdx < 0 || pkIdx >= len(entry.newRow) {
					continue
				}
				if pkInt, ok := exactIntegerValue(entry.newRow[pkIdx]); ok {
					if pkInt > atomic.LoadInt64(&table.AutoIncSeq) {
						atomic.StoreInt64(&table.AutoIncSeq, pkInt)
					}
				}
			}
			var rv RowVersion
			rv.markDeleted(time.Now())
			deletedValueData, derr := encodeVersionedRowFull(entry.oldRow, rv)
			if derr != nil {
				return nil, nil, fmt.Errorf("failed to encode rekey tombstone: %w", derr)
			}
			if err := c.appendPendingWriteTs(ts, PendingWrite{
				TreeName: entry.treeName,
				Key:      string(entry.key),
				Value:    deletedValueData,
				read:     entry.read,
				hasRead:  entry.hasRead,
			}); err != nil {
				return nil, nil, err
			}
			if err := c.appendPendingWriteTs(ts, PendingWrite{
				TreeName:     targetTree,
				Key:          newKeyStr,
				Value:        newValueData,
				IndexUpdates: idxUpdates,
			}); err != nil {
				return nil, nil, err
			}
			return newValueData, idxUpdates, nil
		}
	}

	if err := c.appendPendingWriteTs(ts, PendingWrite{
		TreeName:     entry.treeName,
		Key:          string(entry.key),
		Value:        newValueData,
		IndexUpdates: idxUpdates,
		read:         entry.read,
		hasRead:      entry.hasRead,
	}); err != nil {
		return nil, nil, err
	}

	return newValueData, idxUpdates, nil
}

// attachUpdateRead gives the entry processUpdateRow* appended past n the
// read the scan made of its row (readOnWrite); a row it skipped records
// the read as before.
func (c *Catalog) attachUpdateRead(entries []updateEntry, n int, rd readSig, treeName, key string, value []byte, tree btree.TreeStore) {
	if len(entries) > n {
		entries[len(entries)-1].read, entries[len(entries)-1].hasRead = rd, true
		return
	}
	c.recordManagerRead(treeName, key, value, tree)
}

// bufferUpdateEntries buffers updated rows and their index mutations for
// commit-time application in MVCC buffered mode.
// bufferUpdateEntries buffers each entry's write; after, when not nil,
// runs right after each row's write (AFTER UPDATE triggers fire row by
// row, as in MySQL, so a trigger reading the table sees the rows updated
// so far).
func (c *Catalog) bufferUpdateEntries(table *TableDef, stmt *query.UpdateStmt, entries []updateEntry, ts *catalogTxnState, after func(*updateEntry) error) error {
	if err := StrictConversionError(); err != nil {
		return err // its WHERE or SET met a conversion strict mode refuses
	}
	entries, err := c.updatePartitionTargets(table, stmt, entries)
	if err != nil {
		return err
	}
	fke := NewForeignKeyEnforcer(c)
	untrackReferenceRows := fke.trackUpdatingReferenceRows(stmt.Table, entries)
	defer untrackReferenceRows()
	for _, entry := range entries {
		written := ts.pendingLen()
		if fkErr := fke.OnUpdateRow(context.Background(), stmt.Table, entry.oldRow, entry.newRow); fkErr != nil {
			return fmt.Errorf("foreign key constraint: %w", fkErr)
		}
		// A cascade that reached this row (a self-referencing key) buffered
		// it already: update the row as the cascade left it, or its index
		// entries are stale and the new value counts as its own duplicate
		// (applyUpdateEntries does the same on the direct path).
		if ts.pendingLen() > written {
			if pw, ok := ts.getPendingWriteMap()[entry.treeName].get(string(entry.key)); ok {
				if row, live, err := decodeLiveRow(pw.Value, len(table.Columns)); err == nil && live {
					entry.oldRow = row
				}
			}
		}
		if _, _, err := c.bufferUpdateEntry(table, stmt, &entry, ts); err != nil {
			return err
		}
		if after != nil {
			if err := after(&entry); err != nil {
				return err
			}
		}
	}
	return nil
}

// UPDATE reports matched rows; MySQL clients that do not ask for found
// rows (CLIENT_FOUND_ROWS) get the rows whose values changed instead. A
// caller that wants that count passes a counter in the context.

type changedRowsKey struct{}

// WithChangedRowsCounter returns ctx with a counter that UPDATE statements
// run with it add their changed rows to.
func WithChangedRowsCounter(ctx context.Context, n *int64) context.Context {
	return context.WithValue(ctx, changedRowsKey{}, n)
}

func addChangedRows(ctx context.Context, entries []updateEntry) {
	if ctx == nil {
		return
	}
	n, _ := ctx.Value(changedRowsKey{}).(*int64)
	if n == nil {
		return
	}
	for _, e := range entries {
		if rowValuesChanged(e.oldRow, e.newRow) {
			*n++
		}
	}
}

func rowValuesChanged(old, updated []interface{}) bool {
	if len(old) != len(updated) {
		return true
	}
	for i := range old {
		if (old[i] == nil) != (updated[i] == nil) || compareValues(old[i], updated[i]) != 0 {
			return true
		}
	}
	return false
}

// derivedSourceColumns returns the column names of an UPDATE join source
// that is a derived table or a CTE (nil for a base table).
func (c *Catalog) derivedSourceColumns(tref *query.TableRef, args []interface{}) []string {
	if tref.Alias != "" && (tref.Subquery != nil || tref.SubqueryStmt != nil) {
		cols, _, err := c.executeDerivedTable(tref, args)
		if err != nil {
			return nil
		}
		return cols
	}
	if tref.Subquery == nil && tref.SubqueryStmt == nil {
		if res, ok := c.lookupCTEResult(tref.Name); ok && tref.Alias != "" {
			return append([]string(nil), res.columns...)
		}
	}
	return nil
}

// storedRowMatches reports whether a stored row is live and satisfies
// where. The index paths of UPDATE and DELETE record a read only for such
// rows, as the scan paths do: candidates from an index on a shared prefix
// (Quartz's (SCHED_NAME, TRIGGER_STATE)) are every row of the table, and
// recording them all made the COMMIT fail whenever another transaction
// changed any of them (Metabase's scheduler). An evaluation error counts as
// a match, so the read stays recorded.
func (c *Catalog) storedRowMatches(table *TableDef, valueData []byte, where query.Expression, args []interface{}) bool {
	row, live, err := decodeLiveRow(valueData, len(table.Columns))
	if err != nil {
		return true
	}
	if !live {
		return false
	}
	if where == nil || hasStatefulPredicate(where) {
		return true
	}
	matched, err := evaluateWhere(c, row, table.Columns, where, args)
	return err != nil || matched
}

// uniqueKeyHolder returns the row holding a committed unique index key as
// the transaction sees it: none when its buffered writes deleted the key
// last, and the row they put there when they deleted the committed
// holder's entry and wrote the key again (UPDATE t SET a = NULL WHERE
// id = 5, INSERT a row with 5's old value, then an UPDATE moving it on:
// the committed holder, no longer matching the WHERE, made it 1062).
func (c *Catalog) uniqueKeyHolder(ts *catalogTxnState, table *TableDef, def *IndexDef, idxName string, idxTree btree.TreeStore, key string, pendingKeys *pendingTreeWrites) ([]byte, bool) {
	holder, err := idxTree.Get([]byte(key))
	if err != nil {
		return nil, false
	}
	if ts == nil {
		return holder, true
	}
	st := ts.pendingIndexKeyState(idxName, key)
	if st < 0 {
		return nil, false
	}
	if st == 0 || pendingKeys == nil {
		return holder, true
	}
	for _, rk := range ts.pendingIndexRows(idxName, key) {
		pw, ok := pendingKeys.get(rk)
		if !ok || pw.Value == nil {
			continue
		}
		row, live, err := decodeLiveRow(pw.Value, len(table.Columns))
		if err != nil || !live {
			continue
		}
		if k, ok := buildCompositeIndexKey(table, def, row); ok && k == key {
			return []byte(rk), true
		}
	}
	return holder, true
}

// uniqueHolderUpdated reports whether the row holding a unique index key
// (holder is the index entry's value, the row's key) is one this UPDATE
// also writes, judged by its WHERE: its old value may be gone by the time
// this row is written, so the scan leaves the duplicate check to the
// write, which runs in the statement's row order. A row the WHERE does
// not match keeps its value, and the scan reports the duplicate at once.
func (c *Catalog) uniqueHolderUpdated(table *TableDef, tree btree.TreeStore, holder []byte, pendingKeys *pendingTreeWrites, where query.Expression, args []interface{}) bool {
	if len(holder) == 0 {
		return false
	}
	var data []byte
	if pw, ok := pendingKeys.get(string(holder)); ok {
		data = pw.Value
	} else if tree != nil {
		v, err := tree.Get(holder)
		if err != nil {
			return false
		}
		data = v
	}
	if data == nil {
		return false
	}
	row, live, err := decodeLiveRow(data, len(table.Columns))
	if err != nil || !live {
		return false
	}
	if where == nil || hasStatefulPredicate(where) {
		return true
	}
	matched, err := evaluateWhere(c, row, table.Columns, where, args)
	return err == nil && matched
}

// hasStatefulPredicate reports whether a WHERE built by the engine holds a
// counting predicate (LimitedRowsPredicate, ANDed in by the engine's
// LIMIT rewrite): asking it about a row consumes that row's turn, so a
// probe such as storedRowMatches must not evaluate it. The probe then
// records the read (a superset, which is safe), and the statement's own
// evaluation decides.
func hasStatefulPredicate(e query.Expression) bool {
	switch x := e.(type) {
	case *query.PredicateFunc:
		return x.Stateful
	case *query.BinaryExpr:
		return hasStatefulPredicate(x.Left) || hasStatefulPredicate(x.Right)
	}
	return false
}

// sequentialSetRow is the row SET values are evaluated over. In a MySQL
// session (BindSequentialUpdateSet) it is the row being updated, earlier
// assignments applied; otherwise, and when a value is a join's
// PredicateFunc (multi-table UPDATE, whose values come from the joined rows
// read before any change and which finds its joined row by the stored
// values), it is the stored row.
func sequentialSetRow(stmt *query.UpdateStmt, row, updatedRow []interface{}) []interface{} {
	if len(stmt.Set) < 2 || !updateSetSequential() {
		return row // one item, or the SQL standard's rule (engine API)
	}
	for _, set := range stmt.Set {
		if _, joined := set.Value.(*query.PredicateFunc); joined {
			return row
		}
	}
	return updatedRow
}

// sequentialUpdateSets holds the goroutines whose statements assign SET
// items left to right (MySQL sessions).
var sequentialUpdateSets sync.Map

// BindSequentialUpdateSet makes the calling goroutine's UPDATEs assign
// their SET items left to right, as MySQL does, until the returned
// function is called.
func BindSequentialUpdateSet() func() {
	gid := goroutineID()
	_, had := sequentialUpdateSets.Load(gid)
	sequentialUpdateSets.Store(gid, true)
	return func() {
		if !had {
			sequentialUpdateSets.Delete(gid)
		}
	}
}

func updateSetSequential() bool {
	_, ok := sequentialUpdateSets.Load(goroutineID())
	return ok
}

// conversionFirst is the error an UPDATE's row scan returns: a conversion
// strict mode refuses (s + 0 of '2024-01-01' in the WHERE) that this or an
// earlier row met comes before err, as MySQL stops at it; the scan reads
// rows in order. A row lock wait stays itself.
func conversionFirst(err error) error {
	var wait *RowLockWait
	if cerr := StrictConversionError(); cerr != nil && !errors.As(err, &wait) {
		return cerr
	}
	return err
}

// updateInReadOrder is stmt ordered as MySQL writes its rows in MySQL
// sessions: in the order it reads them through the WHERE's index range
// (rowPickOrder), which decides whether a changed unique value is still
// held when its row is written (UPDATE t SET a = b, b = a WHERE a > 2
// frees a = 4 before the row taking it). Only for statements that change
// a unique key, without their own ORDER BY or LIMIT.
func (c *Catalog) updateInReadOrder(table *TableDef, stmt *query.UpdateStmt) *query.UpdateStmt {
	if !updateSetSequential() || len(stmt.OrderBy) != 0 || stmt.Limit != nil || stmt.Where == nil || !c.setChangesUniqueKey(table, stmt) {
		return stmt
	}
	order := c.rowPickOrder(table, &query.SelectStmt{From: &query.TableRef{Name: table.Name}, Where: stmt.Where})
	if order == nil {
		return stmt
	}
	ordered := *stmt
	ordered.OrderBy = order
	ordered.ReadOrder = true
	return &ordered
}

// setChangesUniqueKey reports whether stmt sets a column of table's
// primary key or of a unique index.
func (c *Catalog) setChangesUniqueKey(table *TableDef, stmt *query.UpdateStmt) bool {
	set := map[string]bool{}
	for _, sc := range stmt.Set {
		set[strings.ToLower(sc.Column)] = true
	}
	for _, name := range table.PrimaryKey {
		if set[strings.ToLower(name)] {
			return true
		}
	}
	for _, idx := range c.indexes {
		if idx == nil || !idx.Unique || !strings.EqualFold(idx.TableName, table.Name) {
			continue
		}
		for _, name := range idx.Columns {
			if set[strings.ToLower(name)] {
				return true
			}
		}
	}
	return false
}

// updatePartitionTargets checks where an UPDATE of a partitioned table
// moves its rows: a row leaving the statement's PARTITION (...) set is
// 1748, and under UPDATE IGNORE that row, or one no partition takes
// (1526), is dropped with the error as a warning, as MySQL does. A table
// with a primary key runs IGNORE row by row in the engine (dml_ignore.go);
// a keyless one failed as a whole, and the set was not checked at all.
func (c *Catalog) updatePartitionTargets(table *TableDef, stmt *query.UpdateStmt, entries []updateEntry) ([]updateEntry, error) {
	if stmt == nil || table.Partition == nil || (!stmt.Ignore && len(stmt.PartitionSet) == 0) {
		return entries, nil
	}
	var selected map[string]bool
	if len(stmt.PartitionSet) > 0 {
		var err error
		if selected, err = selectedPartitions(table, stmt.PartitionSet); err != nil {
			return nil, err
		}
	}
	kept := entries[:0:0]
	for i := range entries {
		v, err := c.partitionValue(table, entries[i].newRow)
		var target string
		if err == nil {
			target, err = table.partitionForValue(v)
		}
		if err == nil && selected != nil && !selected[target] {
			err = errRowNotInPartitionSet
		}
		if IsPartitionMiss(err) {
			if !stmt.Ignore {
				return nil, err
			}
			noteWarning(err)
			continue
		}
		kept = append(kept, entries[i])
	}
	return kept, nil
}

// movedRowKey is the key a keyless row takes when an UPDATE moves it to
// another partition: a new row id, as InnoDB inserts the row there with a
// new DB_ROW_ID (it then follows the partition's other rows in a scan, and
// no tombstone of the old partition shares its key). A table with an
// AUTO_INCREMENT column keeps the row's key: its row ids share that
// counter, which an UPDATE must not advance.
func movedRowKey(table *TableDef) (string, bool) {
	if len(table.PrimaryKey) > 0 {
		return "", false
	}
	for i := range table.Columns {
		if table.Columns[i].AutoIncrement {
			return "", false
		}
	}
	next, err := nextAutoIncrement(table)
	if err != nil {
		return "", false
	}
	return formatKey(next), true
}

// checkAmbiguousSetValues reports MySQL's 1052 for an unqualified name
// in a multi-table UPDATE's SET values that more than one joined table
// has: they are checked as the select list of the join (sel).
func (c *Catalog) checkAmbiguousSetValues(stmt *query.UpdateStmt, sel *query.SelectStmt) error {
	if sel.From == nil {
		return nil
	}
	values := make([]query.Expression, 0, len(stmt.Set))
	for _, set := range stmt.Set {
		if set.Value != nil {
			values = append(values, set.Value)
		}
	}
	if len(values) == 0 {
		return nil
	}
	var from *TableDef
	if t, err := c.getTableLocked(sel.From.Name); err == nil {
		from = t
	} else if t, ok := c.resolveJoinTableDef(sel.From); ok {
		from = t
	}
	chk := *sel
	chk.Columns = values
	chk.OrderBy, chk.GroupBy, chk.Having = nil, nil, nil
	return c.checkAmbiguousColumns(&chk, from)
}
