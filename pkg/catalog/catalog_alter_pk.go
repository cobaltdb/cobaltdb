package catalog

import (
	"errors"
	"fmt"
	"hash/maphash"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// AlterTablePrimaryKey implements ALTER TABLE ... ADD PRIMARY KEY (cols) and,
// with no columns, DROP PRIMARY KEY. Rows are keyed by their primary key
// (a table without one by a row id from AutoIncSeq), so every row is
// written again under its new key and the indexes, which point at row keys,
// are rebuilt. As in MySQL, the new key's columns become NOT NULL and must
// hold distinct, non-NULL values, and an AUTO_INCREMENT column must stay
// the first column of the primary key or of an index. Rolling back a
// transaction restores the definition and the old keys.
func (c *Catalog) AlterTablePrimaryKey(tableName string, columns []string) (err error) {
	return c.alterTablePrimaryKey(tableName, columns, nil, "", false)
}

// AlterTablePrimaryKeyOptions is AlterTablePrimaryKey with the key parts'
// options (`t(20)`, `v DESC`), kept for SHOW CREATE TABLE as CREATE TABLE
// keeps them, and checked as CREATE TABLE's (1089, 1170).
func (c *Catalog) AlterTablePrimaryKeyOptions(tableName string, columns, options []string) error {
	return c.alterTablePrimaryKey(tableName, columns, options, "", false)
}

// ReplacePrimaryKey implements DROP PRIMARY KEY, ADD PRIMARY KEY (columns)
// of one ALTER TABLE as a single change, as MySQL applies them: an
// AUTO_INCREMENT column added by the same statement for the new key
// (Doctrine's `ADD id INT AUTO_INCREMENT, DROP PRIMARY KEY, ADD PRIMARY KEY
// (id)`, Kimai's team members) is never left without a key in between.
func (c *Catalog) ReplacePrimaryKey(tableName string, columns []string) error {
	return c.alterTablePrimaryKey(tableName, columns, nil, "", true)
}

// ReplacePrimaryKeyOptions is ReplacePrimaryKey with the key parts'
// options (AlterTablePrimaryKeyOptions).
func (c *Catalog) ReplacePrimaryKeyOptions(tableName string, columns, options []string) error {
	return c.alterTablePrimaryKey(tableName, columns, options, "", true)
}

// RemovePrimaryKeyColumn takes column out of tableName's primary key ahead
// of ALTER TABLE ... DROP column, as MySQL does: the key keeps its other
// columns (rows that then collide fail with a duplicate key), and a key of
// that column alone is dropped, AUTO_INCREMENT or not (the column goes).
func (c *Catalog) RemovePrimaryKeyColumn(tableName, column string) error {
	c.mu.RLock()
	table, exists := c.tables[tableName]
	var remaining, remainingOpts []string
	if exists {
		withOpts := len(table.PrimaryKeyOptions) == len(table.PrimaryKey)
		for i, pk := range table.PrimaryKey {
			if !strings.EqualFold(pk, column) {
				remaining = append(remaining, pk)
				if withOpts {
					remainingOpts = append(remainingOpts, table.PrimaryKeyOptions[i])
				}
			}
		}
	}
	c.mu.RUnlock()
	if !exists {
		return ErrTableNotFound
	}
	return c.alterTablePrimaryKey(tableName, remaining, remainingOpts, column, false)
}

func (c *Catalog) alterTablePrimaryKey(tableName string, columns, options []string, dropping string, replace bool) (err error) {
	// Exclusive against DML statements and commits (see schemaSeq); lock
	// order forUpdateMu -> c.mu.
	endDDL := c.beginTableDDL(tableName)
	defer func() { endDDL(err == nil) }()
	// The rows are rewritten: readers see it whole.
	defer c.beginApply([]string{tableName})()
	// Rows and indexes are rewritten under the shared catalog lock, the
	// definition published under the exclusive one (runColumnDDL).
	return c.runColumnDDL(func(p *columnDDLPhase) error {
		return c.alterTablePrimaryKeyPhased(tableName, columns, options, dropping, replace, p)
	})
}

func (c *Catalog) alterTablePrimaryKeyPhased(tableName string, columns, options []string, dropping string, replace bool, p *columnDDLPhase) error {
	table, exists := c.tables[tableName]
	if !exists {
		return ErrTableNotFound
	}
	if table.Partition != nil && len(partitionColumnNames(table.Partition)) == 0 && table.Partition.Type == query.PartitionTypeKey {
		// KEY () partitions by the primary key: its rows would move.
		if len(columns) == 0 {
			return fmt.Errorf("Field in list of fields for partition function not found in table") //nolint:staticcheck // MySQL's message (1488)
		}
		return fmt.Errorf("changing the primary key of %s, partitioned by KEY (), is not supported", tableName)
	}
	if (len(columns) == 0 || replace) && len(table.PrimaryKey) == 0 {
		return fmt.Errorf("Can't DROP 'PRIMARY'; check that column/key exists") //nolint:staticcheck // MySQL's message (1091)
	}
	if len(columns) > 0 && len(table.PrimaryKey) > 0 && dropping == "" && !replace {
		return fmt.Errorf("multiple primary key defined")
	}
	if err := virtualPrimaryKeyColumn(table, columns); err != nil {
		return err
	}
	if (len(columns) == 0 || replace) && c.primaryKeyServesForeignKeyLocked(table) {
		return fmt.Errorf("cannot drop index 'PRIMARY': needed in a foreign key constraint")
	}
	// Buffered writes are keyed by the old key and would be committed under
	// it.
	if c.pendingWritesToTableLocked(tableName) {
		return fmt.Errorf("cannot change the primary key of %s while a transaction has uncommitted writes to it", tableName)
	}

	newTable := *table
	newTable.Columns = append([]ColumnDef(nil), table.Columns...)
	newTable.PrimaryKey, newTable.PrimaryKeyOptions = nil, nil
	for i := range newTable.Columns {
		newTable.Columns[i].PrimaryKey = false
	}
	for _, name := range columns {
		idx := -1
		for i, col := range newTable.Columns {
			if strings.EqualFold(col.Name, name) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return fmt.Errorf("Key column '%s' doesn't exist in table", name) //nolint:staticcheck // MySQL's message (1072)
		}
		if newTable.Columns[idx].PrimaryKey {
			return fmt.Errorf("Duplicate column name '%s'", name) //nolint:staticcheck // MySQL's message (1060)
		}
		newTable.Columns[idx].PrimaryKey = true
		newTable.Columns[idx].NotNull = true
		newTable.PrimaryKey = append(newTable.PrimaryKey, newTable.Columns[idx].Name)
	}
	newTable.columnIndices = nil
	newTable.buildColumnIndexCache()
	if len(options) == len(newTable.PrimaryKey) && len(options) > 0 {
		// Key part options, as CREATE TABLE keeps and checks them.
		opts, err := keyPartOptions(&newTable, newTable.PrimaryKey, options)
		if err != nil {
			return err
		}
		newTable.PrimaryKeyOptions = opts
	}
	if len(columns) > 0 && dropping == "" {
		if err := lobKeyPartError(&newTable, newTable.PrimaryKey, newTable.PrimaryKeyOptions); err != nil {
			return err // ADD PRIMARY KEY (t) of a TEXT column (1170)
		}
	}
	if table.Partition != nil && len(newTable.PrimaryKey) > 0 && !keyHoldsAll(newTable.PrimaryKey, partitionColumnNames(table.Partition)) {
		return fmt.Errorf("A PRIMARY KEY must include all columns in the table's partitioning function (prefixed columns are not considered).") //nolint:staticcheck // MySQL's message (1503)
	}
	for _, col := range newTable.Columns {
		if col.AutoIncrement && !strings.EqualFold(col.Name, dropping) && !c.autoIncrementIsKeyLocked(&newTable, col.Name) {
			return fmt.Errorf("Incorrect table definition; there can be only one auto column and it must be defined as a key") //nolint:staticcheck // MySQL's message (1075)
		}
	}

	// The rows under their old and new keys (pkRows: in memory, then in
	// scratch trees), new keys taken in old key order.
	tree, hasTree := c.rowStoreLocked(table)
	oldSeq := atomic.LoadInt64(&table.AutoIncSeq)
	seq := oldSeq
	moved := c.newPKRows()
	handedOff := false
	defer func() {
		if !handedOff {
			moved.close()
		}
	}()
	if hasTree {
		if err := c.collectPrimaryKeyRows(table, &newTable, tree, &seq, moved); err != nil {
			return err
		}
	}

	// The rows move to their new keys and the indexes follow them before
	// the definition is published; a failure or a redo puts both back.
	indexesRebuilt := false
	var defChanges []indexDefChange
	restore := func() error {
		if !hasTree {
			return nil
		}
		if err := moveRows(tree, moved.new, moved.old); err != nil {
			return err
		}
		if !indexesRebuilt || c.tables[table.Name] != table {
			return nil // a table dropped meanwhile has no indexes left
		}
		_, err := c.rebuildIndexesSharedLocked(table, true)
		return err
	}
	fail := func(err error) error {
		if rerr := restore(); rerr != nil {
			return fmt.Errorf("%w (restoring the rows of %s: %v)", err, tableName, rerr) //nolint:errorlint // the cause stays wrapped
		}
		return err
	}
	if hasTree {
		if err := moveRows(tree, moved.old, moved.new); err != nil {
			return fail(err)
		}
		indexesRebuilt = true
		var err error
		defChanges, err = c.rebuildIndexesSharedLocked(table, false)
		if err != nil {
			return fail(err)
		}
	}
	if err := p.publish(); err != nil {
		if rerr := restore(); rerr != nil {
			// Not the redo sentinel: the rows could not be put back.
			return fmt.Errorf("ALTER TABLE %s: restoring rows before running again: %w", tableName, rerr)
		}
		return err
	}
	// Exclusive from here: catalog state may change.
	c.freezeIndexOrderLocked(table)

	var histogram *savedColumnHistogram
	if len(newTable.PrimaryKey) == 1 {
		histogram = saveColumnHistogram(table, newTable.PrimaryKey[0])
	}
	if c.isCurrentTxnActive() {
		handedOff = true // the undo entry holds the rows (pkRows)
		c.appendUndoEntry(undoEntry{
			action:               undoAlterPrimaryKey,
			oldHistogram:         histogram,
			tableName:            tableName,
			oldColumns:           append([]ColumnDef(nil), table.Columns...),
			oldPrimaryKeyColumns: append([]string(nil), table.PrimaryKey...),
			// The old key's part options ride on tableDef, which this
			// action does not otherwise use (no field per undo entry).
			tableDef:      &TableDef{PrimaryKeyOptions: append([]string(nil), table.PrimaryKeyOptions...)},
			movedRows:     moved,
			oldAutoIncSeq: oldSeq,
		})
	}

	table.Columns = newTable.Columns
	table.PrimaryKey, table.PrimaryKeyOptions = newTable.PrimaryKey, newTable.PrimaryKeyOptions
	table.buildColumnIndexCache()
	atomic.StoreInt64(&table.AutoIncSeq, seq)
	// Indexes whose rebuild changed their definition (an older composite
	// index gaining NULL entries, a fold change) take it now.
	if err := c.applyIndexDefChangesLocked(defChanges); err != nil {
		return err
	}
	if histogram != nil {
		return c.storeWithoutColumnHistogram(table, histogram.name)
	}
	return c.storeTableDef(table)
}

// pkRows holds the rows an ALTER TABLE ADD/DROP PRIMARY KEY moves, each
// set keyed by store key: old under their old keys, new under their new
// ones (tombstones whose new key a live row or an earlier tombstone takes
// are left out). Both are indexEntries: in memory up to
// indexEntryMemBytes, then in a scratch tree, so a 1M-row table no longer
// needs 400 MB of heap. An undo entry keeps them until its transaction
// ends (putTxnState closes them; a runtime cleanup closes those of
// entries dropped otherwise, by a savepoint rollback).
type pkRows struct {
	old, new *indexEntries
}

func (c *Catalog) newPKRows() *pkRows {
	r := &pkRows{old: c.newIndexEntries(), new: c.newIndexEntries()}
	runtime.AddCleanup(r, func(sets [2]*indexEntries) {
		sets[0].close()
		sets[1].close()
	}, [2]*indexEntries{r.old, r.new})
	return r
}

func (r *pkRows) close() {
	if r != nil {
		r.old.close()
		r.new.close()
	}
}

// collectPrimaryKeyRows reads table's rows into moved, keyed by
// newTable's primary key (a keyless table by row ids from *seq). Live rows
// must have distinct new keys (1062 for the first repeat in key order);
// keys are told apart by a keyDedupe, which holds a hash per key in
// memory and the keys in a scratch file past keyLogMemBytes. A
// partitioned table's rows are read as one store whose keys lead with
// the partition's position: a row keeps its partition, as the new key
// holds every partitioning column.
func (c *Catalog) collectPrimaryKeyRows(table, newTable *TableDef, tree btree.TreeStore, seq *int64, moved *pkRows) error {
	prefix := 0
	if table.Partition != nil {
		prefix = 2
	}
	seen := newKeyDedupe(c, nil)
	defer seen.close()
	// mark remembers k, reporting whether it was met before.
	mark := func(k string) (bool, error) {
		h := maphash.String(unionHashSeed, k)
		i, err := seen.find(k, h)
		if err != nil || i >= 0 {
			return true, err
		}
		_, err = seen.insert(k, h)
		return false, err
	}
	tombs := c.newIndexEntries()
	defer tombs.close()
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return fmt.Errorf("failed to scan table for ALTER TABLE: %w", err)
	}
	defer iter.Close()
	for iter.HasNext() {
		key, data, err := iter.Next()
		if err != nil {
			return fmt.Errorf("failed to read row during ALTER TABLE: %w", err)
		}
		if key == nil {
			break
		}
		vrow, err := decodeVersionedRow(data, len(table.Columns))
		if err != nil {
			return fmt.Errorf("failed to decode row in table %s during ALTER TABLE: %w", table.Name, err)
		}
		deleted := vrow.Version.DeletedAt > 0
		var k string
		if len(newTable.PrimaryKey) == 0 {
			*seq++
			k = formatKey(*seq)
		} else {
			pk, ok := buildCompositePK(newTable, vrow.Data)
			if !ok {
				if deleted {
					continue
				}
				return fmt.Errorf("Invalid use of NULL value") //nolint:staticcheck // MySQL's message (1138): a row holds NULL in a new primary key column
			}
			k = pk
		}
		stored := string(key[:prefix]) + k
		rowData := append([]byte(nil), data...)
		if err := moved.old.add(append([]byte(nil), key...), rowData); err != nil {
			return err
		}
		if deleted {
			// A tombstone (kept for AS OF queries) whose key an earlier
			// one took is dropped; one whose key a live row takes too,
			// below.
			if taken, err := mark("T" + stored); err != nil || taken {
				if err != nil {
					return err
				}
				continue
			}
			if err := tombs.add([]byte(stored), rowData); err != nil {
				return err
			}
			continue
		}
		taken, err := mark("L" + k)
		if err != nil {
			return err
		}
		if taken {
			shown := make([]string, len(newTable.PrimaryKey))
			for i, name := range newTable.PrimaryKey {
				if idx := newTable.GetColumnIndex(name); idx >= 0 && idx < len(vrow.Data) {
					shown[i] = fmt.Sprint(vrow.Data[idx])
				}
			}
			v := strings.Join(shown, "-")
			return &DuplicateKeyError{Table: table.Name, Key: "PRIMARY", Value: v,
				msg: fmt.Sprintf("duplicate entry '%s' for key 'PRIMARY'", v)}
		}
		if err := moved.new.add([]byte(stored), rowData); err != nil {
			return err
		}
	}
	r, err := tombs.reader()
	if err != nil {
		return err
	}
	defer r.close()
	for {
		t, ok, err := r.next()
		if err != nil || !ok {
			return err
		}
		k := "L" + string(t[0][prefix:])
		if i, err := seen.find(k, maphash.String(unionHashSeed, k)); err != nil || i >= 0 {
			if err != nil {
				return err
			}
			continue
		}
		if err := moved.new.add(t[0], t[1]); err != nil {
			return err
		}
	}
}

// moveRows deletes the keys of from from a row store and writes the rows
// of to, both in key order a batch at a time. A key missing from the
// store (vacuum may delete a tombstone meanwhile) is skipped, so a move
// can be undone by swapping the arguments.
func moveRows(tree btree.TreeStore, from, to *indexEntries) error {
	r, err := from.reader()
	if err != nil {
		return err
	}
	var keys, vals [][]byte
	for {
		e, ok, err := r.next()
		if err != nil {
			r.close()
			return err
		}
		if ok {
			keys = append(keys, e[0])
		}
		if len(keys) == addColumnChunk || (!ok && len(keys) > 0) {
			if err := tree.DeleteBatch(keys); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
				r.close()
				return fmt.Errorf("failed to remove row during ALTER TABLE: %w", err)
			}
			keys = keys[:0]
		}
		if !ok {
			break
		}
	}
	r.close()
	if r, err = to.reader(); err != nil {
		return err
	}
	defer r.close()
	for {
		e, ok, err := r.next()
		if err != nil {
			return err
		}
		if ok {
			keys = append(keys, e[0])
			vals = append(vals, e[1])
		}
		if len(keys) == addColumnChunk || (!ok && len(keys) > 0) {
			if err := tree.PutBatch(keys, vals); err != nil {
				return fmt.Errorf("failed to write row during ALTER TABLE: %w", err)
			}
			keys, vals = keys[:0], vals[:0]
		}
		if !ok {
			return nil
		}
	}
}

// rebuildIndexesSharedLocked rebuilds a table's indexes from its rows
// under the shared catalog lock (the table is marked, beginTableDDL, and
// its applyGuard active, so no write reaches it and its reads wait)
// without changing an index definition: an index whose rebuild changes
// it (rebuiltIndexDef: an older composite index gaining NULL entries, a
// fold change) gets the entries of its new definition, which the caller
// applies once the exclusive lock is held (applyIndexDefChangesLocked).
// keepDefs builds every index for its definition as it is instead (an
// undo putting the indexes back). Unlike rebuildTableIndexesLocked it
// moves no row (rekeyNumericPrimaryKeysLocked): its caller keyed every
// row by its values.
func (c *Catalog) rebuildIndexesSharedLocked(table *TableDef, keepDefs bool) ([]indexDefChange, error) {
	var names []string
	for name, idxDef := range c.indexes {
		if idxDef.TableName == table.Name {
			names = append(names, name)
		}
	}
	trees := c.tableDataTreesLocked(table)
	if len(trees) == 0 {
		return nil, nil
	}
	sort.Strings(names)
	var changes []indexDefChange
	for _, name := range names {
		idxTree, ok := c.indexTrees[name]
		if !ok || idxTree == nil {
			continue
		}
		idxDef := c.indexes[name]
		var entries *indexEntries
		var err error
		if keepDefs {
			entries, err = c.collectIndexEntries(table, idxDef, trees)
		} else {
			var rebuilt IndexDef
			rebuilt, entries, err = c.rebuiltIndexDef(table, idxDef, trees)
			if err == nil && indexDefFlagsDiffer(idxDef, &rebuilt) {
				changes = append(changes, indexDefChange{def: idxDef, rebuilt: rebuilt})
			}
		}
		if err != nil {
			return changes, err
		}
		err = c.replaceTreeEntriesMarkedLocked(idxTree, entries)
		entries.close()
		if err != nil {
			return changes, fmt.Errorf("failed to rewrite index %s during rebuild: %w", name, err)
		}
	}
	return changes, nil
}

// indexDefChange is an index definition whose tree a shared-lock rebuild
// filled for its rebuilt form (rebuildIndexesSharedLocked).
type indexDefChange struct {
	def     *IndexDef
	rebuilt IndexDef
}

// indexDefFlagsDiffer reports whether a rebuild changed the definition
// flags its keys depend on.
func indexDefFlagsDiffer(a, b *IndexDef) bool {
	return a.NullEntries != b.NullEntries || a.Folded != b.Folded || a.FoldVersion != b.FoldVersion
}

// applyIndexDefChangesLocked gives the indexes rebuilt under the shared
// lock their new definitions (under the exclusive lock).
func (c *Catalog) applyIndexDefChangesLocked(changes []indexDefChange) error {
	for _, ch := range changes {
		if c.indexes[ch.def.Name] != ch.def {
			continue // dropped meanwhile
		}
		ch.def.NullEntries, ch.def.Folded, ch.def.FoldVersion = ch.rebuilt.NullEntries, ch.rebuilt.Folded, ch.rebuilt.FoldVersion
		if err := c.storeIndexDef(ch.def); err != nil {
			return err
		}
	}
	return nil
}

// undoAlterPrimaryKeyEntry restores the definition and the row keys an
// ALTER TABLE ADD/DROP PRIMARY KEY replaced.
func (c *Catalog) undoAlterPrimaryKeyEntry(entry undoEntry, errorPrefix string) error {
	tbl, exists := c.tables[entry.tableName]
	if !exists {
		return nil
	}
	entry.oldHistogram.restore(tbl)
	tbl.Columns = entry.oldColumns
	tbl.PrimaryKey = entry.oldPrimaryKeyColumns
	tbl.PrimaryKeyOptions = nil
	if entry.tableDef != nil && len(entry.tableDef.PrimaryKeyOptions) > 0 {
		tbl.PrimaryKeyOptions = entry.tableDef.PrimaryKeyOptions
	}
	tbl.buildColumnIndexCache()
	atomic.StoreInt64(&tbl.AutoIncSeq, entry.oldAutoIncSeq)
	if tree, ok := c.rowStoreByNameLocked(entry.tableName); ok && entry.movedRows != nil {
		if err := moveRows(tree, entry.movedRows.new, entry.movedRows.old); err != nil {
			return fmt.Errorf("%s restoring rows of %s after primary key undo: %w", errorPrefix, entry.tableName, err)
		}
		if err := c.rebuildTableIndexesLocked(entry.tableName); err != nil {
			return fmt.Errorf("%s restoring rows of %s after primary key undo: %w", errorPrefix, entry.tableName, err)
		}
	}
	if err := c.storeTableDef(tbl); err != nil {
		return fmt.Errorf("%s storing table def %s after primary key undo: %w", errorPrefix, entry.tableName, err)
	}
	return nil
}

// autoIncrementIsKeyLocked reports whether column is the first column of
// the table's primary key or of an index, which MySQL requires of an
// AUTO_INCREMENT column.
func (c *Catalog) autoIncrementIsKeyLocked(table *TableDef, column string) bool {
	if len(table.PrimaryKey) > 0 && strings.EqualFold(table.PrimaryKey[0], column) {
		return true
	}
	for _, idx := range c.indexes {
		if strings.EqualFold(idx.TableName, table.Name) && len(idx.Columns) > 0 &&
			strings.EqualFold(idx.Columns[0], column) {
			return true
		}
	}
	return false
}

// pendingWritesToTableLocked reports whether any open transaction has
// buffered writes to tableName. It reads each transaction's writtenTrees:
// its pendingWrites slice is appended (buffered INSERT) and cleared (COMMIT)
// without c.mu, so reading it here was a data race.
func (c *Catalog) pendingWritesToTableLocked(tableName string) bool {
	for i := range c.goroutineTxnShards {
		shard := &c.goroutineTxnShards[i]
		shard.mu.RLock()
		for _, ts := range shard.m {
			if trees := ts.writtenTrees.Load(); trees != nil {
				for _, t := range *trees {
					if t == tableName {
						shard.mu.RUnlock()
						return true
					}
				}
			}
		}
		shard.mu.RUnlock()
	}
	c.parked.mu.Lock()
	for _, ts := range c.parked.m {
		if trees := ts.writtenTrees.Load(); trees != nil {
			for _, t := range *trees {
				if t == tableName {
					c.parked.mu.Unlock()
					return true
				}
			}
		}
	}
	c.parked.mu.Unlock()
	return false
}

// Child keys need full leading parts. Incoming references need an exact
// unique replacement for the primary key.
func (c *Catalog) primaryKeyServesForeignKeyLocked(table *TableDef) bool {
	withoutPK := *table
	withoutPK.PrimaryKey = nil
	for _, fk := range table.ForeignKeys {
		if primaryKeyCovers(table, fk.Columns) && !c.keyLeadsWithLocked(&withoutPK, fk.Columns) {
			return true
		}
	}
	return c.referencedKeyNeededLocked(table, table.PrimaryKey, nil)
}
