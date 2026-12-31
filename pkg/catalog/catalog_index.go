package catalog

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func (c *Catalog) CreateIndex(stmt *query.CreateIndexStmt) error {
	return c.createIndex(stmt, false)
}

// ReplaceImplicitIndex builds a user index before replacing its generated
// predecessor. A failed build leaves the original tree and metadata intact.
func (c *Catalog) ReplaceImplicitIndex(stmt *query.CreateIndexStmt) error {
	return c.createIndex(stmt, true)
}

// createIndex builds the index under forUpdateMu held exclusively and the
// catalog lock held shared, then publishes it under the exclusive catalog
// lock. forUpdateMu keeps every commit and DML statement out (they hold it
// shared), so the table's rows cannot change during the build, while plain
// reads of any table go on: building under the exclusive catalog lock
// stalled every statement of the server for the whole build
// (TestCreateIndexDoesNotBlockReads). DDL that does not take forUpdateMu
// waits for the build's shared lock; one that ran between the build and
// the publication (the schema version moved) makes it build again under
// the exclusive lock.
func (c *Catalog) createIndex(stmt *query.CreateIndexStmt, replaceImplicit bool) error {
	// Exclusive against commits validating and applying (see schemaSeq);
	// lock order forUpdateMu -> c.mu.
	endDDL := c.beginTableDDL(stmt.Table)
	defer endDDL(false) // publishIndexLocked records the schema change
	b, err := func() (*indexBuild, error) {
		c.mu.RLock()
		defer c.mu.RUnlock()
		return c.buildIndexLocked(stmt, replaceImplicit)
	}()
	if err != nil || b == nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !b.current(c) {
		if err := b.discard(c, nil); err != nil {
			return err
		}
		if b, err = c.buildIndexLocked(stmt, replaceImplicit); err != nil || b == nil {
			return err
		}
	}
	defer c.invalidateSchemaCache()
	if err := c.publishIndexLocked(b); err != nil {
		return b.discard(c, err)
	}
	return nil
}

// indexBuild is an index populated by buildIndexLocked and not yet
// published, with what it was built from.
type indexBuild struct {
	stmt       *query.CreateIndexStmt
	old        *IndexDef // the implicit index it replaces
	table      *TableDef
	keyColumns []string
	indexDef   *IndexDef
	indexTree  *btree.BTree
	trees      map[string]btree.TreeStore // the row trees read
	schemaVer  uint64
}

// current reports whether nothing the build read changed before the
// exclusive lock was taken.
func (b *indexBuild) current(c *Catalog) bool {
	if c.schemaVersion.Load() != b.schemaVer || c.indexes[b.stmt.Index] != b.old || c.tables[b.stmt.Table] != b.table {
		return false
	}
	for name, tree := range b.trees {
		if c.tableTrees[name] != tree {
			return false
		}
	}
	return true
}

// discard frees the unpublished tree, joining a failure to err.
func (b *indexBuild) discard(c *Catalog, err error) error {
	var cleanup error
	if b.indexTree.IsPaged() {
		cleanup = btree.DiscardTree(b.indexTree)
	} else {
		cleanup = c.pool.FreePage(b.indexTree.RootPageID())
	}
	if cleanup != nil {
		return errors.Join(err, fmt.Errorf("discarding index %s: %w", b.stmt.Index, cleanup))
	}
	return err
}

// buildIndexLocked checks the statement and populates the new index's
// tree; it returns nil for an IF NOT EXISTS index that exists. The caller
// holds c.mu (shared at least) and forUpdateMu exclusively.
func (c *Catalog) buildIndexLocked(stmt *query.CreateIndexStmt, replaceImplicit bool) (_ *indexBuild, err error) {
	schemaVer := c.schemaVersion.Load()
	old := c.indexes[stmt.Index]
	if old != nil {
		if !replaceImplicit && stmt.IfNotExists {
			return nil, nil
		}
		if !replaceImplicit || !old.Implicit || old.TableName != stmt.Table ||
			(c.indexNeededByForeignKeyLocked(stmt.Index) && !c.implicitIndexCoveredByLocked(stmt.Index, stmt.Columns, stmt.ColumnOptions)) {
			return nil, fmt.Errorf("%w: %s", ErrIndexExists, stmt.Index)
		}
	} else if replaceImplicit {
		return nil, ErrIndexNotFound
	}

	// Verify table exists
	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return nil, err
	}
	// Verify all index columns exist in the table; key parts take the
	// column's declared spelling, as MySQL lists them.
	keyColumns := make([]string, len(stmt.Columns)) // the statement may be cached and reused
	for i, colName := range stmt.Columns {
		ci := table.GetColumnIndex(colName)
		if ci < 0 {
			return nil, fmt.Errorf("column '%s' not found in table '%s'", colName, stmt.Table)
		}
		keyColumns[i] = table.Columns[ci].Name
	}
	if err := duplicateKeyPart(stmt.Columns); err != nil {
		return nil, err
	}
	if stmt.Unique && !stmt.Hidden && table.Partition != nil && updateSetSequential() {
		names := partitionColumnNames(table.Partition)
		if len(names) == 0 && table.Partition.Type == query.PartitionTypeKey {
			names = table.PrimaryKey // KEY () partitions by the primary key
		}
		if !keyHoldsAll(keyColumns, names) {
			return nil, fmt.Errorf("A UNIQUE INDEX must include all columns in the table's partitioning function (prefixed columns are not considered).") //nolint:staticcheck // MySQL's message (1503)
		}
	}

	if stmt.Spatial {
		if err := checkSpatialIndexColumns(table, keyColumns); err != nil {
			return nil, err
		}
	}
	if !stmt.Hidden && !stmt.Implicit && !stmt.Spatial {
		if err := lobKeyPartError(table, keyColumns, stmt.ColumnOptions); err != nil {
			return nil, err
		}
	}
	columnOptions, err := keyPartOptions(table, keyColumns, stmt.ColumnOptions)
	if err != nil {
		return nil, err
	}

	// Create B+Tree for the index
	indexTree, err := btree.NewBTree(c.pool)
	if err != nil {
		return nil, err
	}

	indexDef := &IndexDef{
		Name:        stmt.Index,
		TableName:   stmt.Table,
		Columns:     keyColumns,
		Unique:      stmt.Unique,
		RootPageID:  indexTree.RootPageID(),
		Status:      IndexBuilding,
		Temporary:   table.Temporary,
		Folded:      indexFolds(table, stmt.Columns),
		FoldVersion: foldVersionFor(indexFolds(table, stmt.Columns)),
		Invisible:   stmt.Invisible,
		NullEntries: !stmt.Unique && len(stmt.Columns) > 1,
		Hidden:      stmt.Hidden,
		Implicit:    stmt.Implicit,
		Spatial:     stmt.Spatial,
		Seq:         nextIndexSeq(),
	}
	if stmt.KeyName != "" && stmt.KeyName != stmt.Index {
		indexDef.KeyName = stmt.KeyName
	}
	if stmt.Seq > 0 {
		indexDef.Seq = stmt.Seq
	}
	indexDef.Comment = stmt.Comment
	if len(columnOptions) == len(stmt.Columns) {
		indexDef.ColumnOptions = cloneStringSlice(columnOptions)
	}
	if !stmt.Hidden && !stmt.Spatial {
		indexDef.PrefixLengths = uniquePrefixLengths(table, keyColumns, columnOptions)
	}
	b := &indexBuild{
		stmt: stmt, old: old, table: table, keyColumns: keyColumns,
		indexDef: indexDef, indexTree: indexTree,
		trees: map[string]btree.TreeStore{}, schemaVer: schemaVer,
	}

	// Until publication no other reader, transaction or catalog entry
	// owns the new tree. Reclaim it even if population stops partway.
	defer func() {
		if err != nil {
			err = b.discard(c, err)
		}
	}()

	// No commit or DML statement runs during the build (forUpdateMu), so
	// the rows read are the table's until publication. (A background
	// build under a read lock alone, concurrently with buffered DML,
	// raced on the catalog maps and left the index diverged from the
	// table.) A partitioned table's rows are in its partition trees (it
	// read the table's own tree, which holds none: the index stayed
	// empty, and lookups through it missed every row written before it).
	for _, treeName := range table.getPartitionTreeNames() {
		tree := c.tableTrees[treeName]
		b.trees[treeName] = tree
		if tree == nil {
			continue
		}
		pendingWrites := c.pendingWritesForTable(treeName)
		if err := c.populateIndexVisibleRowsLocked(indexTree, indexDef, table, tree, pendingWrites); err != nil {
			return nil, fmt.Errorf("failed to populate index %s: %w", stmt.Index, err)
		}
	}
	if indexBuildHook != nil {
		indexBuildHook(stmt.Index)
	}
	return b, nil
}

// indexBuildHook, when set by a test, runs after an index is populated and
// before it is published.
var indexBuildHook func(index string)

// publishIndexLocked stores a built index and makes it the table's; the
// caller holds c.mu exclusively and discards the tree on failure.
func (c *Catalog) publishIndexLocked(b *indexBuild) error {
	stmt, table, indexDef, old := b.stmt, b.table, b.indexDef, b.old
	// A single-part unique key excludes a histogram on its column. Wait
	// until the build succeeds, then persist both changes before publication.
	var histogram *savedColumnHistogram
	if indexDef.Unique && len(b.keyColumns) == 1 {
		histogram = saveColumnHistogram(table, b.keyColumns[0])
	}
	if histogram != nil {
		if err := c.storeWithoutColumnHistogram(table, histogram.name); err != nil {
			return err
		}
	}
	indexDef.Status = IndexActive
	if err := c.storeIndexDef(indexDef); err != nil {
		if histogram != nil {
			histogram.restore(table)
			if restoreErr := c.storeTableDef(table); restoreErr != nil {
				return errors.Join(err, fmt.Errorf("restoring histogram for %s: %w", table.Name, restoreErr))
			}
		}
		return err
	}
	if c.isCurrentTxnActive() {
		if old != nil {
			c.appendUndoEntry(undoEntry{
				action: undoDropIndex, indexName: stmt.Index,
				indexDef: old, indexTree: c.indexTrees[stmt.Index],
			})
		}
		c.appendUndoEntry(undoEntry{action: undoCreateIndex, indexName: stmt.Index, tableName: table.Name, oldHistogram: histogram})
	}
	c.indexes[stmt.Index] = indexDef
	c.indexTrees[stmt.Index] = b.indexTree
	c.noteSchemaChange(stmt.Table)
	return nil
}

func (c *Catalog) pendingWritesForTable(tableName string) *pendingTreeWrites {
	ts := c.getCurrentTxn()
	if ts == nil || ts.pendingLen() == 0 {
		return nil
	}
	return ts.getPendingWriteMap()[tableName]
}

func (c *Catalog) populateIndexVisibleRowsLocked(indexTree btree.TreeStore, indexDef *IndexDef, table *TableDef, tree btree.TreeStore, pendingWrites *pendingTreeWrites) error {
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.HasNext() {
		key, valueData, iterErr := iter.Next()
		if iterErr != nil {
			return iterErr
		}
		if shadowed := pendingWrites.has(string(key)); shadowed {
			continue
		}
		if err := c.addIndexRowLocked(indexTree, indexDef, table, key, valueData); err != nil {
			return err
		}
	}
	for key, pw := range pendingWrites.all() {
		if pw.Value == nil {
			continue
		}
		if err := c.addIndexRowLocked(indexTree, indexDef, table, []byte(key), pw.Value); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) addIndexRowLocked(indexTree btree.TreeStore, indexDef *IndexDef, table *TableDef, key, valueData []byte) error {
	row, live, err := decodeLiveRow(valueData, len(table.Columns))
	if err != nil {
		return fmt.Errorf("failed to decode row in table %s while populating index %s: %w", table.Name, indexDef.Name, err)
	}
	if !live {
		// Soft-deleted rows remain in the table tree as MVCC tombstones; live
		// indexes never carry tombstone entries (DELETE removes them), so
		// population must skip them too — otherwise a UNIQUE index built
		// after a delete spuriously rejects re-inserting that value.
		return nil
	}
	indexKey, ok := buildCompositeIndexKey(table, indexDef, row)
	if !ok {
		return nil
	}
	if indexDef.Unique {
		if existingKey, err := indexTree.Get([]byte(indexKey)); err == nil && string(existingKey) != string(key) {
			return duplicateIndexRowError(table, indexDef, indexDef.Name, indexKey, row)
		}
		return indexTree.Put([]byte(indexKey), key)
	}
	compoundKey := indexKey + "\x00" + string(key)
	return indexTree.Put([]byte(compoundKey), key)
}

// populateIndexLocked fills an index tree from a table scan. Must be called
// with Catalog.mu held (or with external guarantees that the table is stable).
func (c *Catalog) populateIndexLocked(indexTree btree.TreeStore, indexDef *IndexDef, table *TableDef, tree btree.TreeStore) error {
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return err
	}
	defer iter.Close()
	for iter.HasNext() {
		key, valueData, iterErr := iter.Next()
		if iterErr != nil {
			return iterErr
		}
		row, live, err := decodeLiveRow(valueData, len(table.Columns))
		if err != nil {
			return fmt.Errorf("failed to decode row in table %s while populating index %s: %w", table.Name, indexDef.Name, err)
		}
		if !live {
			// Skip MVCC tombstones: live indexes never carry entries for
			// soft-deleted rows (DELETE removes them).
			continue
		}
		indexKey, ok := buildCompositeIndexKey(table, indexDef, row)
		if !ok {
			continue
		}
		if indexDef.Unique {
			if existingKey, err := indexTree.Get([]byte(indexKey)); err == nil && string(existingKey) != string(key) {
				return duplicateIndexRowError(table, indexDef, indexDef.Name, indexKey, row)
			}
			if err := indexTree.Put([]byte(indexKey), key); err != nil {
				return err
			}
		} else {
			compoundKey := indexKey + "\x00" + string(key)
			if err := indexTree.Put([]byte(compoundKey), key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Catalog) deleteIndexDef(name string, index *IndexDef) error {
	if index.Temporary {
		return nil
	}
	return c.deleteCatalogDef("idx:" + name)
}

func (c *Catalog) storeIndexDef(index *IndexDef) error {
	if index.Temporary {
		return nil
	}
	key := []byte("idx:" + index.Name)
	data, err := json.Marshal(index)
	if err != nil {
		return err
	}

	if c.tree != nil {
		return c.tree.Put(key, data)
	}
	return nil
}

func (c *Catalog) GetIndex(name string) (*IndexDef, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	index, exists := c.indexes[name]
	if !exists {
		return nil, ErrIndexNotFound
	}
	return cloneIndexDef(index), nil
}

// indexSelectivityScore estimates how selective an equality lookup on
// (tableName, idxName, colName) is: higher is better. Primary keys win over
// UNIQUE indexes, which win over higher-distinct-count columns from ANALYZE
// TABLE statistics (instead of blindly picking the leftmost AND conjunct).
func (c *Catalog) indexSelectivityScore(tableName, idxName, colName string) uint64 {
	if idxName == "__PK__" {
		return ^uint64(0)
	}
	if idxDef, ok := c.indexes[idxName]; ok && idxDef != nil && idxDef.Unique {
		return ^uint64(0) - 1
	}
	if ts, ok := c.stats[tableName]; ok && ts != nil && ts.ColumnStats != nil {
		if cs, ok := ts.ColumnStats[colName]; ok && cs != nil && cs.DistinctCount > 0 {
			return cs.DistinctCount
		}
	}
	return 0
}

func (c *Catalog) findUsableIndexWithArgs(tableName string, where query.Expression, args []interface{}) (string, string, interface{}) {
	if where == nil {
		return "", "", nil
	}

	switch expr := where.(type) {
	case *query.BinaryExpr:
		// Recurse into AND conditions and pick the most selective indexed column
		// (PK > UNIQUE > highest ANALYZE DistinctCount > left-to-right tie-break).
		if expr.Operator == query.TokenAnd {
			lName, lCol, lVal := c.findUsableIndexWithArgs(tableName, expr.Left, args)
			rName, rCol, rVal := c.findUsableIndexWithArgs(tableName, expr.Right, args)
			if lName == "" {
				return rName, rCol, rVal
			}
			if rName == "" {
				return lName, lCol, lVal
			}
			if c.indexSelectivityScore(tableName, rName, rCol) > c.indexSelectivityScore(tableName, lName, lCol) {
				return rName, rCol, rVal
			}
			return lName, lCol, lVal
		}

		if expr.Operator == query.TokenEq {
			// Check if left side is a column identifier
			if ident, ok := expr.Left.(*query.Identifier); ok {
				colName := ident.Name
				// Check if there's an index on this column
				if idxName := c.lookupIndexFor(tableName, colName); idxName != "" {
					if searchVal := c.extractLiteralValue(expr.Right, args); searchVal != nil {
						return idxName, colName, searchVal
					}
				}
				// Check if this is the PRIMARY KEY column
				if table, exists := c.tables[tableName]; exists && len(table.PrimaryKey) == 1 && table.PrimaryKey[0] == colName && pkServesColumn(table, colName) {
					searchVal := c.extractLiteralValue(expr.Right, args)
					if searchVal != nil {
						return "__PK__", colName, searchVal
					}
				}
			}
			// Also check right side: value = column
			if ident, ok := expr.Right.(*query.Identifier); ok {
				colName := ident.Name
				if idxName := c.lookupIndexFor(tableName, colName); idxName != "" {
					if searchVal := c.extractLiteralValue(expr.Left, args); searchVal != nil {
						return idxName, colName, searchVal
					}
				}
				// Check if this is the PRIMARY KEY column
				if table, exists := c.tables[tableName]; exists && len(table.PrimaryKey) == 1 && table.PrimaryKey[0] == colName && pkServesColumn(table, colName) {
					searchVal := c.extractLiteralValue(expr.Left, args)
					if searchVal != nil {
						return "__PK__", colName, searchVal
					}
				}
			}
		}
	}
	return "", "", nil
}

// lookupIndexFor returns an active index that can list every row whose
// colName equals a value: a single-column index on it, or else a
// composite index that starts with it and whose other columns are all NOT
// NULL. A composite index has no entry for a row with NULL in any of its
// columns, so a lookup through UNIQUE (b, d) missed rows where d is NULL.
// "" when there is none.
func (c *Catalog) lookupIndexFor(tableName, colName string) string {
	table := c.tables[tableName]
	best := ""
	for idxName, idxDef := range c.indexes {
		if idxDef.Status != IndexActive || idxDef.TableName != tableName || len(idxDef.Columns) == 0 || idxDef.Columns[0] != colName {
			continue
		}
		if !indexServesColumn(table, idxDef, colName) {
			continue
		}
		if len(idxDef.Columns) == 1 {
			if best == "" || len(c.indexes[best].Columns) > 1 || idxName < best {
				best = idxName
			}
			continue
		}
		if table == nil || (!indexHoldsNulls(idxDef) && !columnsNotNull(table, idxDef.Columns[1:])) {
			continue
		}
		if best == "" || (len(c.indexes[best].Columns) > 1 && idxName < best) {
			best = idxName
		}
	}
	return best
}

// columnsNotNull reports whether every named column is declared NOT NULL
// or belongs to the primary key.
func columnsNotNull(table *TableDef, names []string) bool {
	for _, name := range names {
		col := columnByName(table, name)
		if col == nil || !(col.NotNull || col.PrimaryKey || containsFold(table.PrimaryKey, name)) {
			return false
		}
	}
	return true
}

func (c *Catalog) extractLiteralValue(expr query.Expression, args []interface{}) interface{} {
	switch v := expr.(type) {
	case *query.NumberLiteral:
		// Integer literals must keep full int64 precision: going through the
		// float64 Value corrupts values above 2^53, producing a wrong index
		// key and a silent empty result for large integer PK lookups.
		// Evaluate keeps BIGINT, BIGINT UNSIGNED and exact DECIMAL literals.
		val, _ := v.Evaluate(nil)
		return val
	case *query.StringLiteral:
		return v.Value
	case *query.BooleanLiteral:
		return v.Value
	case *query.PlaceholderExpr:
		if args != nil && v.Index < len(args) {
			return args[v.Index]
		}
		return nil
	default:
		return nil
	}
}

func (c *Catalog) useIndexForQueryWithArgs(tableName string, where query.Expression, args []interface{}, aliases ...string) ([]string, bool, error) {
	where = unqualifyIndexExpr(where, tableName, aliases)
	if c.invisibleColumns.Load() {
		// LOWER(email) = ? served by a functional index (catalog_invisible.go)
		where = functionalIndexWhere(c.tables[tableName], where, append([]string{tableName}, aliases...))
	}
	keys, ok, complete, err := c.indexKeysForWhereFrom(tableName, where, args)
	if err != nil {
		return keys, ok, err
	}
	if !ok {
		// A column looked up again and again in one statement (a
		// correlated subquery) gets a statement index; its keys include
		// the transaction's rows.
		if adhoc, served := c.adhocIndexKeys(tableName, where, args); served {
			return adhoc, true, nil
		}
		return keys, ok, err
	}
	// Point lookups already hold every key a matching row can have: the
	// primary key names it, and index lookups add the transaction's pending
	// rows for the value (pendingIndexRows). Adding every written key made
	// each statement of a transaction cost O(rows written): 20,000
	// `UPDATE ... WHERE id = ?` in one transaction took 139 s.
	ts := c.getCurrentTxn()
	if ts == nil || ts.pendingLen() == 0 {
		return keys, true, nil
	}
	pending, has := ts.getPendingWriteMap()[tableName]
	if !has {
		return keys, true, nil
	}
	if t := c.tables[tableName]; t == nil || t.Partition != nil {
		return nil, false, nil // partition trees: scan, as before
	}
	if complete {
		return keys, true, nil
	}
	// The transaction's buffered writes reach the index trees only at
	// COMMIT, so the rows it wrote are added to the candidates; callers read
	// every candidate through the pending writes and evaluate the WHERE on
	// it. Without this, any statement after a transaction's first write to
	// a table scanned the whole table (sysbench oltp_read_write ran at 21
	// transactions per second on 100,000 rows).
	merged := make([]string, 0, len(keys)+pending.size())
	merged = append(merged, keys...) // keys may be shared: copy
	for k := range pending.keys() {
		merged = append(merged, k)
	}
	return sortedUniqueKeys(merged), true, nil
}

// unqualifyIndexExpr returns where with the column references qualified by
// the scanned table (its name or an alias) unqualified, in the shapes index
// selection reads (comparisons, AND/OR, IN, BETWEEN). Index selection only
// recognizes bare column names, so `WHERE t.id = 5` - every ORM qualifies
// its columns - scanned the whole table. Copies only what it changes; the
// statement's own WHERE is evaluated unchanged.
// hasOtherAlias reports whether aliases name the table other than by its
// own name.
func hasOtherAlias(table string, aliases []string) bool {
	for _, a := range aliases {
		if a != "" && !strings.EqualFold(a, table) {
			return true
		}
	}
	return false
}

func unqualifyIndexExpr(expr query.Expression, table string, aliases []string) query.Expression {
	switch e := expr.(type) {
	case *query.QualifiedIdentifier:
		// An aliased table is named by its alias only (MySQL): in `FROM c
		// x JOIN c ON ...`, c.n is the joined copy's, and reading it as
		// the main table's narrowed x to the wrong rows.
		if strings.EqualFold(e.Table, table) && !hasOtherAlias(table, aliases) {
			return &query.Identifier{Name: e.Column}
		}
		for _, a := range aliases {
			if a != "" && strings.EqualFold(e.Table, a) {
				return &query.Identifier{Name: e.Column}
			}
		}
	case *query.BinaryExpr:
		l, r := unqualifyIndexExpr(e.Left, table, aliases), unqualifyIndexExpr(e.Right, table, aliases)
		if l != e.Left || r != e.Right {
			return &query.BinaryExpr{Left: l, Operator: e.Operator, Right: r}
		}
	case *query.InExpr:
		if x := unqualifyIndexExpr(e.Expr, table, aliases); x != e.Expr {
			cp := *e
			cp.Expr = x
			return &cp
		}
	case *query.BetweenExpr:
		if x := unqualifyIndexExpr(e.Expr, table, aliases); x != e.Expr {
			cp := *e
			cp.Expr = x
			return &cp
		}
	}
	return expr
}

// indexKeysForWhere lists the keys an index or the primary key gives for
// where (committed state); ok is false when where has no usable shape.
func (c *Catalog) indexKeysForWhere(tableName string, where query.Expression, args []interface{}) ([]string, bool, error) {
	keys, ok, _, err := c.indexKeysForWhereFrom(tableName, where, args)
	return keys, ok, err
}

// indexKeysForWhereFrom is indexKeysForWhere that also reports whether the
// keys are complete: they come from point lookups (primary key, or an
// index whose lookup includes the transaction's pending rows), so they
// hold every row that can match, whatever the transaction has written.
func (c *Catalog) indexKeysForWhereFrom(tableName string, where query.Expression, args []interface{}) ([]string, bool, bool, error) {

	// A primary key equality or IN list names the rows; it wins over any
	// other conjunct: `company_id = ? AND id IN (...)` read the company's
	// rows through its index (WHERE order decided) and filtered them.
	// The checks below need several conjuncts or a composite primary key;
	// a lone condition on a plain table (point lookups) skips them.
	conjunctive := isAndExpr(where)
	if conjunctive {
		if pkConj := c.primaryKeyConjunct(tableName, where); pkConj != nil && pkConj != where {
			if keys, ok, complete, err := c.indexKeysForWhereFrom(tableName, pkConj, args); ok || err != nil {
				return keys, ok, complete, err
			}
		}
	}
	if t := c.tables[tableName]; conjunctive || (t != nil && len(t.PrimaryKey) > 1) {
		// Equalities on leading columns of a composite primary key: one row
		// or a key range of the table (catalog_index_composite.go).
		eqs := c.whereEqualities(tableName, where, args)
		if keys, ok, err := c.compositePKKeys(tableName, eqs); ok || err != nil {
			return keys, ok, ok, err
		}
		// Equalities on two or more leading columns of a composite index use
		// the whole prefix (catalog_index_composite.go).
		if conjunctive {
			if keys, ok, err := c.compositePrefixKeysFor(tableName, where, args, eqs); ok || err != nil {
				return keys, ok, ok, err
			}
		}
	}
	// Only use index for exact equality conditions
	// Range scans are more complex and can have edge cases with composite keys
	idxName, colName, searchVal := c.findUsableIndexWithArgs(tableName, where, args)
	if idxName != "" && searchVal != nil {
		// Coerce the search value to the indexed column's declared type before
		// key formatting. Without this, `WHERE id = '2'` on an INTEGER PK
		// builds a string-typed key that never matches, so the result silently
		// depends on whether an index exists. If coercion fails, fall back to
		// a full scan (which applies the engine's comparison semantics) rather
		// than returning an empty result.
		coerced, ok := c.coerceIndexSearchValue(tableName, colName, searchVal)
		if !ok {
			return nil, false, false, nil
		}
		keys, ok, err := c.useIndexForExactMatch(idxName, coerced)
		return keys, ok, ok, err
	}

	keys, ok, complete, err := c.indexCandidateKeys(tableName, where, args)
	if err != nil {
		return nil, false, false, err
	}
	if ok {
		return sortedUniqueKeys(keys), true, complete, nil
	}
	if _, pkeys, pok, perr := c.prefixKeyedIndexKeys(tableName, where, args); perr != nil {
		return nil, false, false, perr
	} else if pok {
		return pkeys, true, false, nil
	}
	return nil, false, false, nil
}

// isAndExpr reports a top-level AND.
func isAndExpr(e query.Expression) bool {
	b, ok := e.(*query.BinaryExpr)
	return ok && b.Operator == query.TokenAnd
}

// primaryKeyConjunct returns the top-level conjunct of where that is an
// equality or an IN list of literals/placeholders on the table's single
// primary key column, or nil.
func (c *Catalog) primaryKeyConjunct(tableName string, where query.Expression) query.Expression {
	table := c.tables[tableName]
	if table == nil || len(table.PrimaryKey) != 1 || !pkServesColumn(table, table.PrimaryKey[0]) {
		return nil
	}
	pk := table.PrimaryKey[0]
	isPK := func(e query.Expression) bool {
		id, ok := e.(*query.Identifier)
		return ok && strings.EqualFold(id.Name, pk)
	}
	isValue := func(e query.Expression) bool {
		switch e.(type) {
		case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
			return true
		}
		return false
	}
	for _, cj := range andConjuncts(where) {
		switch e := cj.(type) {
		case *query.BinaryExpr:
			if e.Operator == query.TokenEq && ((isPK(e.Left) && isValue(e.Right)) || (isPK(e.Right) && isValue(e.Left))) {
				return cj
			}
		case *query.InExpr:
			if e.Not || e.Subquery != nil || e.Compare != 0 || !isPK(e.Expr) || len(e.List) == 0 {
				continue
			}
			all := true
			for _, item := range e.List {
				if !isValue(item) {
					all = false
					break
				}
			}
			if all {
				return cj
			}
		}
	}
	return nil
}

// maxIndexBetweenValues is the widest INTEGER BETWEEN range served as point
// lookups (one per value) instead of a table scan.
const maxIndexBetweenValues = 1024

// indexCandidateKeys lists, through indexes and primary-key lookups, the
// keys of every row that can satisfy where; ok is false when where has no
// shape it can serve. It covers what findUsableIndexWithArgs does not:
// col IN (literals), OR of indexable conditions (each side looked up) and
// a narrow BETWEEN on an INTEGER column. These all scanned the table: an
// ORM's WHERE id IN (...) on 200,000 rows took 200 ms instead of
// microseconds. Callers evaluate where on every row they fetch, so the
// keys only need to be a superset of the matches; they may repeat.
func (c *Catalog) indexCandidateKeys(tableName string, where query.Expression, args []interface{}) ([]string, bool, bool, error) {
	switch expr := where.(type) {
	case *query.BinaryExpr:
		switch expr.Operator {
		case query.TokenAnd:
			// col >= a AND col < b: one range.
			if keys, ok, err := c.textRangePairKeys(tableName, expr.Left, expr.Right, args); ok || err != nil {
				return keys, ok, ok, err
			}
			// a = 1 AND b = 2 over a composite index (a, b): the prefix,
			// also as a side of an OR, which is what (a, b) IN ((1, 2),
			// ...) becomes; it read the whole table (4.7 s for 500 pairs
			// over 20,000 rows). The lookup includes the transaction's
			// own rows (pendingIndexRows), so the candidates are complete.
			if eqs := c.whereEqualities(tableName, expr, args); len(eqs) >= 2 {
				if keys, ok, err := c.compositePrefixKeysFor(tableName, expr, args, eqs); ok || err != nil {
					return keys, ok, ok, err
				}
			}
			if keys, ok, complete, err := c.indexCandidateKeys(tableName, expr.Left, args); ok || err != nil {
				return keys, ok, complete, err
			}
			return c.indexCandidateKeys(tableName, expr.Right, args)
		case query.TokenOr:
			left, ok, lComplete, err := c.indexCandidateKeys(tableName, expr.Left, args)
			if !ok || err != nil {
				return nil, false, false, err
			}
			right, ok, rComplete, err := c.indexCandidateKeys(tableName, expr.Right, args)
			if !ok || err != nil {
				return nil, false, false, err
			}
			return append(left, right...), true, lComplete && rComplete, nil
		case query.TokenEq:
			idxName, colName, val := c.findUsableIndexWithArgs(tableName, expr, args)
			if idxName == "" {
				return nil, false, false, nil
			}
			return c.exactLookupValues(tableName, colName, []interface{}{val})
		case query.TokenGt, query.TokenGte, query.TokenLt, query.TokenLte, query.TokenNeq:
			if m := c.positiveMatchExpr(expr, args); m != nil {
				keys, ok, err := c.ftsCandidateKeys(tableName, m, args)
				return keys, ok, false, err
			}
			if expr.Operator == query.TokenNeq {
				return nil, false, false, nil
			}
			if keys, ok, err := c.pkLowerBoundKeys(tableName, expr, args); ok || err != nil {
				return keys, ok, ok, err
			}
			if b, ok := c.textBound(tableName, expr, args); ok {
				if b.lower {
					return withOwnRows(c.textRangeKeys(tableName, b.col, &b, nil))
				}
				return withOwnRows(c.textRangeKeys(tableName, b.col, nil, &b))
			}
			return nil, false, false, nil
		}
	case *query.InExpr:
		ident, ok := expr.Expr.(*query.Identifier)
		if ok && !expr.Not && expr.Subquery != nil && expr.Compare == 0 {
			// Point lookups of the subquery's values, like an IN list: the
			// transaction's own rows for each value come from the pending
			// index overlay, so the candidates are complete. They used to
			// be marked incomplete, adding every key the transaction wrote
			// to each such statement (O(writes) per statement).
			keys, ok, err := c.inSubqueryIndexKeys(tableName, ident.Name, expr.Subquery, args)
			return keys, ok, ok, err
		}
		if !ok || expr.Not || expr.Subquery != nil {
			return nil, false, false, nil
		}
		vals := make([]interface{}, 0, len(expr.List))
		for _, item := range expr.List {
			if _, isNull := item.(*query.NullLiteral); isNull {
				continue // NULL never equals anything
			}
			v := c.extractLiteralValue(item, args)
			if v == nil {
				return nil, false, false, nil
			}
			v, keep, usable := c.integerColumnInValue(tableName, ident.Name, v)
			if !usable {
				return nil, false, false, nil
			}
			if keep {
				vals = append(vals, v)
			}
		}
		return c.exactLookupValues(tableName, ident.Name, vals)
	case *query.LikeExpr:
		return withOwnRows(c.likePrefixKeys(tableName, expr, args))
	case *query.MatchExpr:
		keys, ok, err := c.ftsCandidateKeys(tableName, expr, args)
		return keys, ok, false, err
	case *query.BetweenExpr:
		ident, ok := expr.Expr.(*query.Identifier)
		if !ok || expr.Not {
			return nil, false, false, nil
		}
		table := c.tables[tableName]
		if table == nil {
			return nil, false, false, nil
		}
		if col := columnByName(table, ident.Name); col == nil || col.Type != "INTEGER" {
			lo, okLo := c.extractLiteralValue(expr.Lower, args).(string)
			hi, okHi := c.extractLiteralValue(expr.Upper, args).(string)
			if col == nil || !okLo || !okHi {
				return nil, false, false, nil
			}
			if noDateBetweenBound(table, col.Name, lo, hi) {
				return nil, false, false, nil
			}
			return withOwnRows(c.textRangeKeys(tableName, col.Name, &textRangeBound{col: col.Name, val: lo, inclusive: true, lower: true},
				&textRangeBound{col: col.Name, val: hi, inclusive: true}))
		}
		lo, okLo := coerceValueForColumnType(c.extractLiteralValue(expr.Lower, args), "INTEGER")
		hi, okHi := coerceValueForColumnType(c.extractLiteralValue(expr.Upper, args), "INTEGER")
		if !okLo || !okHi {
			return nil, false, false, nil
		}
		from, to := lo.(int64), hi.(int64)
		if to < from {
			return []string{}, c.indexForColumn(tableName, ident.Name) != "", true, nil
		}
		if to-from >= maxIndexBetweenValues || to-from < 0 { // < 0: overflow
			_, exactLo := exactIntLiteral(c.extractLiteralValue(expr.Lower, args))
			_, exactHi := exactIntLiteral(c.extractLiteralValue(expr.Upper, args))
			if exactLo && exactHi {
				return withOwnRows(c.pkRangeKeys(tableName, ident.Name, from, to))
			}
			return nil, false, false, nil
		}
		vals := make([]interface{}, 0, to-from+1)
		for v := from; ; v++ {
			vals = append(vals, v)
			if v == to {
				break
			}
		}
		return c.exactLookupValues(tableName, ident.Name, vals)
	}
	return nil, false, false, nil
}

// withOwnRows marks candidate keys from a text range, LIKE prefix or
// primary-key range lookup, which add the transaction's rows in the range
// from the pending index overlay (textRangeKeys, pkRangeKeys): they are
// complete.
func withOwnRows(keys []string, ok bool, err error) ([]string, bool, bool, error) {
	return keys, ok, ok, err
}

// exactLookupValues is indexLookupValues for candidate keys: point lookups
// include the transaction's own rows (useIndexForExactMatch reads the
// pending index overlay), so they are complete.
func (c *Catalog) exactLookupValues(tableName, colName string, vals []interface{}) ([]string, bool, bool, error) {
	keys, ok, err := c.indexLookupValues(tableName, colName, vals)
	return keys, ok, ok, err
}

// exactIntLiteral returns v as an int64 when it is an integer, or a float
// with an integral value. Strings are refused: a comparison with a string
// may follow string order, which an integer key range does not cover.
func exactIntLiteral(v interface{}) (int64, bool) {
	switch x := v.(type) {
	case int:
		return int64(x), true
	case int64:
		return x, true
	case int32:
		return int64(x), true
	case float64:
		if x == math.Trunc(x) && x >= -9.007199254740992e15 && x <= 9.007199254740992e15 {
			return int64(x), true
		}
	}
	return 0, false
}

// pkLowerBoundKeys serves pk > v and pk >= v (or v < pk, v <= pk) with
// v >= 0 on a single INTEGER primary key from the table's sorted keys.
func (c *Catalog) pkLowerBoundKeys(tableName string, expr *query.BinaryExpr, args []interface{}) ([]string, bool, error) {
	op := expr.Operator
	ident, isIdent := expr.Left.(*query.Identifier)
	valExpr := expr.Right
	if !isIdent {
		if ident, isIdent = expr.Right.(*query.Identifier); !isIdent {
			return nil, false, nil
		}
		valExpr = expr.Left
		op = map[query.TokenType]query.TokenType{query.TokenGt: query.TokenLt, query.TokenGte: query.TokenLte,
			query.TokenLt: query.TokenGt, query.TokenLte: query.TokenGte}[op]
	}
	v, ok := exactIntLiteral(c.extractLiteralValue(valExpr, args))
	if !ok {
		return nil, false, nil
	}
	switch op {
	case query.TokenGte:
	case query.TokenGt:
		if v == math.MaxInt64 {
			return c.pkRangeKeys(tableName, ident.Name, 1, 0) // empty
		}
		v++
	case query.TokenLt, query.TokenLte:
		// An upper bound alone also covers negative keys, which do not sort
		// numerically; served only when the smallest key is not negative.
		if op == query.TokenLt {
			if v == math.MinInt64 {
				return c.pkRangeKeys(tableName, ident.Name, 1, 0) // empty
			}
			v--
		}
		if v < 0 || !c.pkKeysNonNegative(tableName) {
			return nil, false, nil
		}
		return c.pkRangeKeys(tableName, ident.Name, 0, v)
	default:
		return nil, false, nil
	}
	return c.pkRangeKeys(tableName, ident.Name, v, math.MaxInt64)
}

// pkRangeKeys lists the keys of the rows whose single INTEGER primary key
// colName lies in [from, to], read from the table tree's sorted key set.
// Integer keys are zero-padded to 20 characters, so they sort numerically
// only when not negative: from must be >= 0. ok is false when the range
// holds more than a quarter of the table (a scan is cheaper) or when the
// tree keeps no sorted keys.
// pkKeysNonNegative reports whether the table tree's smallest key is a
// non-negative integer key (a negative one sorts before every other).
func (c *Catalog) pkKeysNonNegative(tableName string) bool {
	table := c.tables[tableName]
	if table == nil {
		return false
	}
	tree, ok := c.tableKeyPager(table)
	if !ok {
		return false
	}
	first, err := tree.KeysPage("", 1, false)
	return err == nil && (len(first) == 0 || !strings.Contains(first[0], "-"))
}

func (c *Catalog) pkRangeKeys(tableName, colName string, from, to int64) ([]string, bool, error) {
	table := c.tables[tableName]
	if table == nil || table.Type == "foreign" || from < 0 || len(table.PrimaryKey) != 1 || table.PrimaryKey[0] != colName {
		return nil, false, nil
	}
	if col := columnByName(table, colName); col == nil || col.Type != "INTEGER" {
		return nil, false, nil
	}
	// A partitioned table's keys are in its partition trees, each read
	// alike (the range read every partition's rows: id > 199000 took 170
	// ms of 200,000 rows).
	treeNames := []string{tableName}
	if table.Partition != nil {
		treeNames = table.getPartitionTreeNames()
	}
	type rangedTree interface {
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		Size() int
	}
	trees := make([]rangedTree, 0, len(treeNames))
	size := 0
	for _, name := range treeNames {
		stored, exists := c.tableTrees[name]
		if !exists {
			continue
		}
		tree, ok := c.tableTreeForRead(name, stored).(rangedTree)
		if !ok {
			return nil, false, nil
		}
		trees = append(trees, tree)
		size += tree.Size()
	}
	if len(trees) == 0 {
		return nil, false, nil
	}
	if to < from {
		return []string{}, true, nil
	}
	// A partitioned table read in index order (INSERT ... SELECT,
	// BindOrderedPartitionReads) takes the range unless it holds every
	// row, as MySQL reads a primary key range then (a scan reads the
	// partitions one after the other).
	most := size / 4
	if _, ordered := orderedPartitionReads.Load(goroutineID()); ordered && table.Partition != nil {
		most = size - 1
	}
	var keys []string
	for _, tree := range trees {
		limit := most - len(keys)
		if limit < 0 {
			limit = 0 // a negative limit is none
		}
		part, ok, err := tree.KeysInRange([]byte(formatKey(from)), []byte(formatKey(to)), limit)
		if !ok || err != nil {
			return part, ok, err
		}
		if len(trees) == 1 {
			keys = part
		} else {
			keys = append(keys, part...)
		}
	}
	// The transaction's own rows in the range: the table tree learns them
	// at COMMIT. Negative keys sort before formatKey(0) ("000...-5"), so a
	// range from 0 takes every pending key below its end; they cannot
	// match from > 0.
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		var start []byte
		if from > 0 {
			start = []byte(formatKey(from))
		}
		for _, name := range treeNames {
			if own := ts.pendingTreeRangeKeys(name, start, []byte(formatKey(to))); len(own) > 0 {
				keys = append(append([]string(nil), keys...), own...)
			}
		}
	}
	if len(trees) > 1 {
		keys = sortedUniqueKeys(keys) // a moved row's key in two partitions
	}
	return keys, true, nil
}

// indexForColumn returns the index serving equality lookups on colName
// ("__PK__" for a single-column primary key), or "".
func (c *Catalog) indexForColumn(tableName, colName string) string {
	if idxName := c.lookupIndexFor(tableName, colName); idxName != "" {
		return idxName
	}
	if table, exists := c.tables[tableName]; exists && len(table.PrimaryKey) == 1 && table.PrimaryKey[0] == colName && pkServesColumn(table, colName) {
		return "__PK__"
	}
	return ""
}

// indexLookupValues returns the keys of the rows whose colName equals one
// of vals, through the column's index; ok is false when there is no index
// or a value cannot be converted to the column's type exactly.
func (c *Catalog) indexLookupValues(tableName, colName string, vals []interface{}) ([]string, bool, error) {
	idxName := c.indexForColumn(tableName, colName)
	if idxName == "" {
		return nil, false, nil
	}
	coerced := make([]interface{}, len(vals))
	for i, v := range vals {
		cv, ok := c.coerceIndexSearchValue(tableName, colName, v)
		if !ok {
			return nil, false, nil
		}
		coerced[i] = cv
	}
	keys := []string{}
	for _, v := range coerced {
		found, ok, err := c.useIndexForExactMatch(idxName, v)
		if err != nil || !ok {
			return nil, false, err
		}
		keys = append(keys, found...)
	}
	return keys, true, nil
}

// sortedUniqueKeys sorts keys and drops repeats, so rows fetched through
// several lookups come back once and in table-scan order.
func sortedUniqueKeys(keys []string) []string {
	sort.Strings(keys)
	out := keys[:0]
	for _, k := range keys {
		if len(out) == 0 || k != out[len(out)-1] {
			out = append(out, k)
		}
	}
	return out
}

// coerceIndexSearchValue converts searchVal to the Go type produced by the
// row decoder for the given column's declared SQL type, so that index key
// formatting (formatKeyComponent / typeTaggedKey) matches the stored keys.
// Returns ok=false when the value cannot be represented in the column's type,
// in which case the caller must fall back to a full table scan.
func (c *Catalog) coerceIndexSearchValue(tableName, colName string, searchVal interface{}) (interface{}, bool) {
	table, exists := c.tables[tableName]
	if !exists {
		return searchVal, true
	}
	colIdx := table.GetColumnIndex(colName)
	if colIdx < 0 {
		return searchVal, true
	}
	return coerceValueForColumnType(datetimeSearchValue(&table.Columns[colIdx], searchVal), table.Columns[colIdx].Type)
}

// datetimeSearchValue normalizes a string looked up in a DATETIME or
// TIMESTAMP column as writes store it ('2024-01-31' -> '2024-01-31
// 00:00:00'), so an index lookup finds the rows a comparison matches.
func datetimeSearchValue(col *ColumnDef, v interface{}) interface{} {
	if t, ok := temporalFromNumber(col, v); ok {
		v = t // d = 20240131 looks up '2024-01-31'
	} else if t, ok := fractionalTemporalNumber(col, v); ok {
		v = t // ts = 20240131101112.123456 looks up '... 10:11:12.123456'
	}
	if col.SQLType != "" && v != nil {
		if l := declaredLimitsFor(col.SQLType); l.isYear {
			if y, ok := yearOfConstant(v); ok {
				return y // y = 24 looks up 2024
			}
			return v
		} else if l.isTime {
			if t, ok := timeComparand(v, l.timeFSP); ok {
				return t // t = '9:00' looks up '09:00:00'
			}
			return v
		}
	}
	s, ok := v.(string)
	if !ok || col.SQLType == "" {
		return v
	}
	l := declaredLimitsFor(col.SQLType)
	if t, ok := canonicalTemporalText(s, l); ok {
		return t // '2001-2-5', '2024-05-06T07:08:09', '20010205'
	}
	if l.isDatetime {
		return normalizeDatetimeText(s, l.datetimeFSP)
	}
	return v
}

// coerceValueForColumnType coerces val to the canonical Go representation for
// the given declared column type (int64 for integer columns, float64 for
// floating-point columns, string for text columns, bool for boolean columns).
// Returns ok=false when the value cannot be losslessly represented.
func coerceValueForColumnType(val interface{}, colType string) (interface{}, bool) {
	t := strings.ToUpper(colType)
	switch {
	case strings.Contains(t, "INT"):
		switch v := val.(type) {
		case int:
			return int64(v), true
		case int32:
			return int64(v), true
		case int64:
			return v, true
		case uint64:
			if v > math.MaxInt64 {
				return nil, false
			}
			return int64(v), true
		case float64:
			if v == float64(int64(v)) && v >= -9.007199254740992e15 && v <= 9.007199254740992e15 {
				return int64(v), true
			}
			return nil, false
		case float32:
			f := float64(v)
			if f == float64(int64(f)) {
				return int64(f), true
			}
			return nil, false
		case string:
			if i, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil {
				return i, true
			}
			if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && f == float64(int64(f)) {
				return int64(f), true
			}
			return nil, false
		default:
			return nil, false
		}
	case strings.Contains(t, "CHAR"), strings.Contains(t, "TEXT"),
		strings.Contains(t, "CLOB"), strings.Contains(t, "STRING"):
		switch v := val.(type) {
		case string:
			return v, true
		case []byte:
			return string(v), true
		default:
			// Number/bool against a text column: comparison semantics are
			// value-dependent, so let the full scan decide.
			return nil, false
		}
	case strings.Contains(t, "REAL"), strings.Contains(t, "FLOA"), strings.Contains(t, "DOUB"),
		strings.Contains(t, "DEC"), strings.Contains(t, "NUMERIC"):
		switch v := val.(type) {
		case float64:
			return v, true
		case float32:
			return float64(v), true
		case int:
			return float64(v), true
		case int64:
			return float64(v), true
		case query.Decimal:
			return v, true
		case string:
			// A value float64 cannot hold is stored as a Decimal
			// (catalog_decimal_exact.go): its key is the Decimal's.
			if d, ok := query.ParseExactDecimal(strings.TrimSpace(v)); ok {
				return d, true
			}
			if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil {
				return f, true
			}
			return nil, false
		default:
			return nil, false
		}
	case strings.Contains(t, "BOOL"):
		if b, ok := val.(bool); ok {
			return b, true
		}
		return nil, false
	default:
		return val, true
	}
}

func (c *Catalog) useIndexForExactMatch(idxName string, searchVal interface{}) (result []string, ok bool, err error) {
	// Special case: PRIMARY KEY lookup
	if idxName == "__PK__" {
		// Use serializePK format for consistency with table storage. Float
		// PKs must use the whole/fractional split of formatFloatKey — the
		// same encoding as the insert path and serializePK. formatKeyComponent
		// truncates fractional floats via int64(v), so rows inserted under
		// the "F:"-tagged key were invisible to equality lookups.
		if fVal, isFloat := searchVal.(float64); isFloat {
			pkKey, _, _ := formatFloatKey(fVal)
			return []string{pkKey}, true, nil
		}
		pkKey, ok := formatKeyComponent(searchVal)
		if !ok {
			pkKey = ValueToStringKey(searchVal)
		}
		return []string{pkKey}, true, nil
	}

	idxDef, idxExists := c.indexes[idxName]
	if !idxExists {
		return nil, false, nil
	}

	indexTree, exists := c.indexTrees[idxName]
	if !exists {
		return nil, false, nil
	}

	var firstCol *ColumnDef
	if t := c.tables[idxDef.TableName]; t != nil && len(idxDef.Columns) > 0 {
		firstCol = columnByName(t, idxDef.Columns[0])
	}
	indexKey := indexColumnKey(idxDef, firstCol, searchVal)
	// The index tree learns the transaction's own rows only at COMMIT. The
	// overlay may repeat a row or name one the tree also has, so the keys
	// are deduplicated (a repeated key returned its row twice).
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if own := ts.pendingIndexRows(idxName, indexKey); len(own) > 0 {
			result = append(result, own...)
			defer func() { result = sortedUniqueKeys(result) }()
		}
	}

	// A single-column unique index maps the value itself to the row. A
	// composite index is searched by its first column only, so its keys
	// ("value\x00rest" for unique indexes too) are scanned by prefix: a
	// point lookup of the first value missed every row, and WHERE a = ?
	// on a UNIQUE (a, b) index returned nothing (UPDATE/DELETE matched
	// nothing).
	if idxDef.Unique && len(idxDef.Columns) == 1 {
		// For unique indexes, just do a point lookup
		pkData, err := indexTree.Get([]byte(indexKey))
		if err != nil {
			// No matching rows
			return result, true, nil
		}
		return append(result, string(pkData)), true, nil
	}

	// For non-unique and composite indexes, scan the range for matching keys
	// Non-unique indexes store: "value\x00pk" -> "pk" to allow multiple rows per value
	startKey := indexKey + "\x00"
	endKey := indexKey + "\x00\xff"

	// A single-column non-unique index's key ends with the row key, so the
	// tree's sorted key set gives the rows without reading values: Scan
	// copied and sorted the value's whole range (a value matching a third
	// of 200,000 rows took 30 ms to list).
	if !idxDef.Unique && len(idxDef.Columns) == 1 {
		if ranged, ok := indexTree.(interface {
			KeysInRange(start, end []byte, limit int) ([]string, bool, error)
		}); ok {
			keys, complete, err := ranged.KeysInRange([]byte(startKey), []byte(endKey), -1)
			if err == nil && complete {
				for _, k := range keys {
					result = append(result, k[len(startKey):])
				}
				return result, true, nil
			}
		}
	}

	iter, err := indexTree.Scan([]byte(startKey), []byte(endKey))
	if err != nil {
		return nil, false, fmt.Errorf("failed to scan index %s: %w", idxName, err)
	}
	defer iter.Close()

	for iter.HasNext() {
		_, pkData, err := iter.Next()
		if err != nil {
			return nil, false, fmt.Errorf("failed to read index %s: %w", idxName, err)
		}
		result = append(result, string(pkData))
	}

	return result, true, nil
}

// ListIndexesByTable returns all regular indexes grouped by table name.
// Each entry is the list of columns for that index. Primary keys are
// included as an index on the table.
func (c *Catalog) ListIndexesByTable() map[string][][]string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	result := make(map[string][][]string)
	for _, idxDef := range c.indexes {
		result[idxDef.TableName] = append(result[idxDef.TableName], idxDef.Columns)
	}
	// Treat primary keys as existing indexes
	for _, tbl := range c.tables {
		if len(tbl.PrimaryKey) > 0 {
			result[tbl.Name] = append(result[tbl.Name], tbl.PrimaryKey)
		}
	}
	return result
}

func (c *Catalog) DropIndex(name string) error {
	return c.dropIndex(name, false, nil)
}

// DropIndexForReplacement defers the FK check until commit during a
// multi-action ALTER. Standalone replacements use ReplaceImplicitIndex.
func (c *Catalog) DropIndexForReplacement(name string, replacement *query.CreateIndexStmt) error {
	return c.dropIndex(name, true, replacement)
}

func (c *Catalog) dropIndex(name string, replacing bool, replacement *query.CreateIndexStmt) error {
	defer c.lockDDLExclusive()()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	idx := c.indexes[name]
	if idx == nil {
		return ErrIndexNotFound
	}
	deferCheck := replacing && c.isCurrentTxnActive()
	if replacement != nil {
		deferCheck = deferCheck && replacement.Index == name && strings.EqualFold(replacement.Table, idx.TableName) &&
			c.implicitIndexCoveredByLocked(name, replacement.Columns, replacement.ColumnOptions)
	}
	return c.dropIndexLocked(name, idx, deferCheck)
}

func (c *Catalog) DropUniqueConstraint(name string) error {
	defer c.lockDDLExclusive()()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	return c.dropUniqueConstraintLocked(name)
}

func (c *Catalog) dropUniqueConstraintLocked(name string) error {
	idx := c.indexes[name]
	if idx == nil {
		return ErrIndexNotFound
	}
	if !idx.Unique {
		return fmt.Errorf("constraint %s is not a UNIQUE constraint", name)
	}
	return c.dropIndexLocked(name, idx, false)
}

// Check dependencies under the same lock as deletion. A rejected drop
// must leave the tree, undo log and transaction read views untouched.
func (c *Catalog) dropIndexLocked(name string, idx *IndexDef, deferCheck bool) error {
	if !deferCheck && !idx.Hidden && c.indexNeededByForeignKeyLocked(name) {
		return fmt.Errorf("Cannot drop index '%s': needed in a foreign key constraint", idx.DisplayName()) //nolint:staticcheck // MySQL's message (1553)
	}
	if err := c.deleteIndexDef(name, idx); err != nil {
		return fmt.Errorf("failed to delete index metadata %s: %w", name, err)
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:             undoDropIndex,
			indexName:          name,
			indexDef:           idx,
			indexTree:          c.indexTrees[name],
			deferredIndexCheck: deferCheck,
			freesTrees:         true,
		})
	} else {
		c.reclaimDroppedTrees(c.indexTrees[name])
	}
	delete(c.indexes, name)
	delete(c.indexTrees, name)
	c.noteTableDefinition(idx.TableName)
	return nil
}

// rebuildTableIndexesLocked rebuilds all regular B-tree indexes for a single
// table by scanning the table data and repopulating each index.  Must be called
// with c.mu held.
func (c *Catalog) rebuildTableIndexesLocked(tableName string) error {
	table, exists := c.tables[tableName]
	if !exists {
		return nil
	}
	trees := c.tableDataTreesLocked(table)
	if len(trees) == 0 {
		return nil
	}
	// Rows keyed as text under a numeric primary key move to their
	// number's key first (catalog_pk_rekey.go), so the indexes point at
	// them there.
	for _, tree := range trees {
		if _, err := c.rekeyNumericPrimaryKeysLocked(table, tree); err != nil {
			return fmt.Errorf("REINDEX %s: %w", tableName, err)
		}
	}

	for idxName, idxDef := range c.indexes {
		if idxDef.TableName != tableName {
			continue
		}
		entries, err := c.rebuiltIndexEntriesLocked(table, idxDef, trees)
		if err != nil {
			return err
		}
		idxTree, ok := c.indexTrees[idxName]
		if !ok || idxTree == nil {
			entries.close()
			continue
		}
		err = c.replaceTreeEntriesLocked(idxTree, entries)
		entries.close()
		if err != nil {
			return fmt.Errorf("failed to rewrite index %s during rebuild: %w", idxName, err)
		}
	}
	return nil
}

// rebuiltIndexEntriesLocked computes the entries of a rebuilt index and
// gives idxDef the definition they were built for (rebuiltIndexDef). The
// caller closes the entries.
func (c *Catalog) rebuiltIndexEntriesLocked(table *TableDef, idxDef *IndexDef, trees []btree.TreeStore) (*indexEntries, error) {
	rebuilt, entries, err := c.rebuiltIndexDef(table, idxDef, trees)
	if err != nil || !indexDefFlagsDiffer(idxDef, &rebuilt) {
		return entries, err
	}
	was := *idxDef
	idxDef.NullEntries, idxDef.Folded, idxDef.FoldVersion = rebuilt.NullEntries, rebuilt.Folded, rebuilt.FoldVersion
	if err := c.storeIndexDef(idxDef); err != nil {
		idxDef.NullEntries, idxDef.Folded, idxDef.FoldVersion = was.NullEntries, was.Folded, was.FoldVersion
		entries.close()
		return nil, err
	}
	return entries, nil
}

// rebuiltIndexDef computes the entries of a rebuilt index and the
// definition they are built for, leaving idxDef alone. A rebuild gives an
// older composite index the rows with NULL values (so prefix lookups can
// use it), folds the keys of case-insensitive columns (or stops folding
// them after a collation change); a unique index whose values collide
// once folded keeps its binary keys, and stays unused for lookups on the
// folding column. The caller closes the entries.
func (c *Catalog) rebuiltIndexDef(table *TableDef, idxDef *IndexDef, trees []btree.TreeStore) (IndexDef, *indexEntries, error) {
	rebuilt := *idxDef
	if !rebuilt.Unique && len(rebuilt.Columns) > 1 && !rebuilt.NullEntries {
		rebuilt.NullEntries = true
	}
	want := indexFolds(table, rebuilt.Columns)
	if want == rebuilt.Folded && (!want || rebuilt.FoldVersion == CurrentFoldVersion) {
		entries, err := c.collectIndexEntries(table, &rebuilt, trees)
		return rebuilt, entries, err
	}
	rebuilt.Folded, rebuilt.FoldVersion = want, 0
	if want {
		rebuilt.FoldVersion = CurrentFoldVersion
	}
	entries, err := c.collectIndexEntries(table, &rebuilt, trees)
	if err == nil && want && rebuilt.Unique {
		if err = entries.finish(); err == nil && entries.hasDuplicates() {
			// Values that collide once folded: the index keeps binary
			// keys and is not used for lookups on the folding column.
			entries.close()
			rebuilt.Folded, rebuilt.FoldVersion = false, 0
			entries, err = c.collectIndexEntries(table, &rebuilt, trees)
		}
	}
	if err != nil {
		entries.close()
		return rebuilt, nil, err
	}
	return rebuilt, entries, nil
}

// tableDataTreesLocked returns the trees holding a table's rows: its
// partition trees for a partitioned table.
func (c *Catalog) tableDataTreesLocked(table *TableDef) []btree.TreeStore {
	var trees []btree.TreeStore
	if table.Partition != nil {
		for _, name := range table.getPartitionTreeNames() {
			if tree, ok := c.tableTrees[name]; ok {
				trees = append(trees, tree)
			}
		}
	} else if tree, ok := c.tableTrees[table.Name]; ok {
		trees = append(trees, tree)
	}
	return trees
}

// expectedIndexEntries computes an index's (key, row key) entries from the
// live rows of the table's trees.
func expectedIndexEntries(table *TableDef, idxDef *IndexDef, trees []btree.TreeStore) ([][2][]byte, error) {
	var entries [][2][]byte
	err := eachExpectedIndexEntry(table, idxDef, trees, func(key, rowKey []byte) error {
		entries = append(entries, [2][]byte{key, rowKey})
		return nil
	})
	return entries, err
}

// collectIndexEntries is expectedIndexEntries into an indexEntries set,
// which moves them to a scratch tree past indexEntryMemBytes. The caller
// closes it.
func (c *Catalog) collectIndexEntries(table *TableDef, idxDef *IndexDef, trees []btree.TreeStore) (*indexEntries, error) {
	entries := c.newIndexEntries()
	if err := eachExpectedIndexEntry(table, idxDef, trees, entries.add); err != nil {
		entries.close()
		return nil, err
	}
	return entries, nil
}

// eachExpectedIndexEntry passes fn each (key, row key) entry of the index
// from the live rows of the table's trees (fresh slices fn may keep).
func eachExpectedIndexEntry(table *TableDef, idxDef *IndexDef, trees []btree.TreeStore, fn func(key, rowKey []byte) error) error {
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("failed to scan table %s for index rebuild: %w", table.Name, err)
		}
		for iter.HasNext() {
			key, valueData, iterErr := iter.Next()
			if iterErr != nil {
				iter.Close()
				return fmt.Errorf("failed to read row during index rebuild: %w", iterErr)
			}
			row, live, err := decodeLiveRow(valueData, len(table.Columns))
			if err != nil {
				iter.Close()
				return fmt.Errorf("failed to decode row in table %s during index rebuild: %w", table.Name, err)
			}
			if !live {
				// Skip MVCC tombstones: live indexes never carry entries for
				// soft-deleted rows (DELETE removes them).
				continue
			}
			indexKey, ok := buildCompositeIndexKey(table, idxDef, row)
			if !ok {
				continue
			}
			rowKey := append([]byte(nil), key...)
			var ferr error
			if idxDef.Unique {
				ferr = fn([]byte(indexKey), rowKey)
			} else {
				ferr = fn([]byte(indexKey+"\x00"+string(key)), rowKey)
			}
			if ferr != nil {
				iter.Close()
				return ferr
			}
		}
		iter.Close()
	}
	return nil
}

// Reindex rebuilds secondary indexes from the table rows: every index of
// the named table, the named index's table, or (name empty) every table.
// It repairs indexes that lost entries, e.g. through the pre-fix PK-update
// bug that pointed new index entries at the tombstoned old key.
// IndexesWithoutNullEntries lists the tables with a non-unique composite
// index built before composite indexes held rows with NULL values
// (IndexDef.NullEntries), or a folded index built with older folding rules
// (IndexDef.FoldVersion); REINDEX of such a table lets lookups use its
// indexes.
func (c *Catalog) IndexesWithoutNullEntries() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	seen := map[string]bool{}
	var tables []string
	for _, idx := range c.indexes {
		oldFold := idx.Folded && idx.FoldVersion < CurrentFoldVersion
		if (idx.Unique || len(idx.Columns) < 2 || idx.NullEntries) && !oldFold || seen[idx.TableName] {
			continue
		}
		if t := c.tables[idx.TableName]; t == nil || t.Temporary {
			continue
		}
		seen[idx.TableName] = true
		tables = append(tables, idx.TableName)
	}
	sort.Strings(tables)
	return tables
}

func (c *Catalog) Reindex(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Index trees are rebuilt in place: readers looking rows up through
	// them meanwhile retry (catalog_apply_guard.go).
	defer c.beginApply([]string{""})()
	if name == "" {
		tables := make([]string, 0, len(c.tables))
		for t := range c.tables {
			tables = append(tables, t)
		}
		sort.Strings(tables)
		for _, t := range tables {
			if err := c.rebuildTableIndexesLocked(t); err != nil {
				return err
			}
		}
		return nil
	}
	if _, ok := c.tables[name]; ok {
		return c.rebuildTableIndexesLocked(name)
	}
	if idx, ok := c.indexes[name]; ok {
		return c.rebuildTableIndexesLocked(idx.TableName)
	}
	return fmt.Errorf("REINDEX: no table or index named %s", name)
}

// replaceTreeContentsLocked makes tree hold exactly entries, in place. The
// tree object is kept: replacing it with a new tree lost every write a
// transaction holding the old one committed afterwards (it applies its COMMIT
// to the tree it cached). All commit locks are held, so no COMMIT can apply
// to the tree while it is rewritten. Callers hold c.mu.
func (c *Catalog) replaceTreeContentsLocked(tree btree.TreeStore, entries [][2][]byte) error {
	for i := range c.commitMu {
		c.commitMu[i].Lock()
	}
	defer func() {
		for i := len(c.commitMu) - 1; i >= 0; i-- {
			c.commitMu[i].Unlock()
		}
	}()
	return replaceTreeContents(tree, entries)
}

// replaceTreeEntriesLocked is replaceTreeContentsLocked for entries held
// by an indexEntries set.
func (c *Catalog) replaceTreeEntriesLocked(tree btree.TreeStore, entries *indexEntries) error {
	for i := range c.commitMu {
		c.commitMu[i].Lock()
	}
	defer func() {
		for i := len(c.commitMu) - 1; i >= 0; i-- {
			c.commitMu[i].Unlock()
		}
	}()
	return replaceTreeFrom(tree, entries)
}

// replaceTreeEntriesMarkedLocked is replaceTreeEntriesLocked for a tree
// of a table the caller's DDL marks (beginTableDDL): no commit, statement
// or replicated write reaches the table's trees while it is marked, so
// the commit locks, which held back every commit of the server for the
// whole rebuild, are not taken.
func (c *Catalog) replaceTreeEntriesMarkedLocked(tree btree.TreeStore, entries *indexEntries) error {
	return replaceTreeFrom(tree, entries)
}

// replaceTreeHook, set by tests only, runs as replaceTreeContents starts.
var replaceTreeHook func()

func replaceTreeContents(tree btree.TreeStore, entries [][2][]byte) error {
	return replaceTreeFrom(tree, memIndexEntries(entries))
}

// replaceTreeFrom makes tree hold the entries (indexEntries: in key order,
// the last of equal keys kept), merged with the tree's keys: only keys the
// entries lack are deleted and only missing or different entries written,
// in sorted batches applied while the scan goes on (both behind its
// position, which a paged tree's scan re-seeks past). Deleting every key
// and putting the unsorted entries one by one made a 1M-row MODIFY spend
// 11 s here.
func replaceTreeFrom(tree btree.TreeStore, entries *indexEntries) error {
	if replaceTreeHook != nil {
		replaceTreeHook()
	}
	src, err := entries.reader()
	if err != nil {
		return err
	}
	defer src.close()
	cur, have, err := src.next()
	if err != nil {
		return err
	}
	advance := func() error {
		var err error
		cur, have, err = src.next()
		return err
	}
	var delKeys, putKeys, putVals [][]byte
	flushDeletes := func() error {
		if err := tree.DeleteBatch(delKeys); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}
		delKeys = delKeys[:0]
		return nil
	}
	put := func(e [2][]byte) error {
		putKeys = append(putKeys, e[0])
		putVals = append(putVals, e[1])
		if len(putKeys) < addColumnChunk {
			return nil
		}
		return flushPuts(tree, &putKeys, &putVals)
	}
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return err
	}
	var prev []byte
	sorted := true
	for sorted && iter.HasNext() {
		key, val, err := iter.Next()
		if err != nil {
			iter.Close()
			return err
		}
		if key == nil {
			break
		}
		if prev != nil && bytes.Compare(key, prev) <= 0 {
			sorted = false // not in key order: replace everything below
			break
		}
		prev = append(prev[:0], key...)
		for have && bytes.Compare(cur[0], key) < 0 {
			if err := put(cur); err != nil {
				iter.Close()
				return err
			}
			if err := advance(); err != nil {
				iter.Close()
				return err
			}
		}
		if have && bytes.Equal(cur[0], key) {
			if !bytes.Equal(cur[1], val) {
				if err := put(cur); err != nil {
					iter.Close()
					return err
				}
			}
			if err := advance(); err != nil {
				iter.Close()
				return err
			}
			continue
		}
		delKeys = append(delKeys, append([]byte(nil), key...))
		if len(delKeys) == addColumnChunk {
			if err := flushDeletes(); err != nil {
				iter.Close()
				return err
			}
		}
	}
	iter.Close()
	if !sorted {
		// Every key goes and every entry is written.
		if err := flushDeletes(); err != nil {
			return err
		}
		if err := flushPuts(tree, &putKeys, &putVals); err != nil {
			return err
		}
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return err
		}
		for iter.HasNext() {
			key, _, err := iter.Next()
			if err != nil {
				iter.Close()
				return err
			}
			if key == nil {
				break
			}
			delKeys = append(delKeys, append([]byte(nil), key...))
		}
		iter.Close()
		if err := flushDeletes(); err != nil {
			return err
		}
		if err := src.rewind(); err != nil {
			return err
		}
		if err := advance(); err != nil {
			return err
		}
	}
	for have {
		if err := put(cur); err != nil {
			return err
		}
		if err := advance(); err != nil {
			return err
		}
	}
	if err := flushDeletes(); err != nil {
		return err
	}
	return flushPuts(tree, &putKeys, &putVals)
}

// flushPuts writes the batch and empties it.
func flushPuts(tree btree.TreeStore, keys, vals *[][]byte) error {
	if len(*keys) == 0 {
		return nil
	}
	if err := tree.PutBatch(*keys, *vals); err != nil {
		return err
	}
	*keys, *vals = (*keys)[:0], (*vals)[:0]
	return nil
}

// indexSeqClock gives indexes increasing creation numbers (IndexDef.Seq):
// the wall clock in nanoseconds, kept increasing within the process.
var indexSeqClock atomic.Int64

func nextIndexSeq() int64 {
	for {
		last := indexSeqClock.Load()
		next := time.Now().UnixNano()
		if next <= last {
			next = last + 1
		}
		if indexSeqClock.CompareAndSwap(last, next) {
			return next
		}
	}
}

// SetIndexInvisible records ALTER INDEX ... VISIBLE|INVISIBLE.
func (c *Catalog) SetIndexInvisible(name string, invisible bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, ok := c.indexes[name]
	if !ok {
		return ErrIndexNotFound
	}
	if idx.Invisible == invisible {
		return nil
	}
	if c.isCurrentTxnActive() {
		before := *idx
		c.appendUndoEntry(undoEntry{action: undoIndexAttributes, indexDef: &before})
	}
	idx.Invisible = invisible
	c.invalidateSchemaCache()
	if err := c.storeIndexDef(idx); err != nil {
		idx.Invisible = !invisible
		return err
	}
	return nil
}

// IndexesNarrowedByDrop describes table's indexes that keep their other
// columns when column is dropped, as MySQL's DROP COLUMN does: an index
// over the column and others loses only that key part (a UNIQUE one
// fails the DROP when the rest repeats, 1062). The engine recreates them
// after AlterTableDropColumn, which drops every index over the column.
// Indexes of the engine's own (hidden, implicit) and those with
// functional key parts are left out.
func (c *Catalog) IndexesNarrowedByDrop(table, column string) []*query.CreateIndexStmt {
	return c.indexesOverColumn(table, column, true)
}

// IndexesOverColumn returns the definitions of table's indexes over
// column, whole: an ALTER TABLE that drops the column and adds one of the
// same name keeps them over the new column, as MySQL finds key parts by
// name in the new definition.
func (c *Catalog) IndexesOverColumn(table, column string) []*query.CreateIndexStmt {
	return c.indexesOverColumn(table, column, false)
}

func (c *Catalog) indexesOverColumn(table, column string, narrow bool) []*query.CreateIndexStmt {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []*query.CreateIndexStmt
	for _, idx := range c.indexes {
		if idx.TableName != table || idx.Hidden || idx.Implicit || idx.Temporary || (narrow && len(idx.Columns) < 2) {
			continue
		}
		pos := -1
		functional := false
		for i, col := range idx.Columns {
			if strings.EqualFold(col, column) {
				pos = i
			}
			if query.IsFunctionalKeyPart(col) || strings.HasPrefix(col, "__fidx_") {
				functional = true
			}
		}
		if pos < 0 || functional {
			continue
		}
		stmt := &query.CreateIndexStmt{
			Index:     idx.Name,
			Table:     table,
			Unique:    idx.Unique,
			Spatial:   idx.Spatial,
			Comment:   idx.Comment,
			Invisible: idx.Invisible,
			KeyName:   idx.KeyName,
			Seq:       idx.Seq,
		}
		for i, col := range idx.Columns {
			if narrow && i == pos {
				continue
			}
			stmt.Columns = append(stmt.Columns, col)
			if len(idx.ColumnOptions) == len(idx.Columns) {
				stmt.ColumnOptions = append(stmt.ColumnOptions, idx.ColumnOptions[i])
			}
		}
		out = append(out, stmt)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	return out
}

// noDateBetweenBound reports a BETWEEN bound of a DATE/DATETIME/TIMESTAMP
// column that names no date: MySQL's BETWEEN reads it as the zero date
// (query's noDateBound), so its text is no index range bound.
func noDateBetweenBound(table *TableDef, column, lo, hi string) bool {
	col := columnByName(table, column)
	if col == nil || col.SQLType == "" || declaredLimitsFor(col.SQLType).temporal == temporalNone {
		return false
	}
	_, okLo := parseFlexibleTime(lo)
	_, okHi := parseFlexibleTime(hi)
	return !okLo || !okHi
}

// duplicateKeyPart refuses a key naming a column twice (MySQL's 1060,
// with the spelling the statement used last): KEY (a, a) was created
// with the column repeated.
func duplicateKeyPart(columns []string) error {
	for i, col := range columns {
		for _, earlier := range columns[:i] {
			if strings.EqualFold(col, earlier) {
				return &KeyDefinitionError{fmt.Sprintf("Duplicate column name '%s'", col)} // MySQL's 1060
			}
		}
	}
	return nil
}

// integerColumnInValue is the value an IN list item v of an INTEGER
// column is looked up by: a string that is no number compares by its
// leading number, as MySQL compares them ('a' is 0, '2x' 2), so it is
// looked up as that integer (g IN ('a', 2) reads index kg, as MySQL's
// range does), or not at all when no integer equals it ('2.5'). usable
// is false when the lookup cannot stand for the comparison.
func (c *Catalog) integerColumnInValue(tableName, colName string, v interface{}) (out interface{}, keep, usable bool) {
	s, isText := v.(string)
	table := c.tables[tableName]
	if !isText || table == nil {
		return v, true, true
	}
	col := columnByName(table, colName)
	if col == nil || col.Type != "INTEGER" {
		return v, true, true
	}
	if _, ok := c.coerceIndexSearchValue(tableName, colName, v); ok {
		return v, true, true
	}
	f, ok := toFloat64(quietArithmeticOperand(s))
	if !ok || math.IsNaN(f) || math.Abs(f) > 9.007199254740992e15 {
		return v, false, false
	}
	if f != math.Trunc(f) {
		return nil, false, true // no integer equals it
	}
	return int64(f), true, true
}
