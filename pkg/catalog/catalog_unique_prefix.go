package catalog

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// UNIQUE secondary indexes with column prefixes (`UNIQUE KEY u (s(3))`).
//
// MySQL keeps such values unique within the prefix only: "If you specify
// a prefix value for a column in a UNIQUE index, the column values must be
// unique within the prefix length"; the length counts characters for
// nonbinary string types and bytes for binary ones
// (https://dev.mysql.com/doc/refman/8.4/en/create-index.html). Such an
// index stores the prefix of each prefixed part (IndexDef.PrefixLengths),
// taken before the collation folds it, as MySQL compares the prefix under
// the column's collation: under utf8mb4_unicode_ci 'ßa' and 'ss' differ at
// one character ('ß' against 's') although 'ß' folds to 'ss'.
//
// Every key a write derives goes through indexColumnKey, so inserts,
// updates, deletes, row locks on unique keys, commit validation, REPLACE
// on the direct path, rebuilds, CHECK TABLE and WAL replay share the
// prefix. Reads cannot use such keys to find values (a key holds only the
// value's start), so a prefix-keyed index serves no lookup, range, ordered
// walk or count (indexServesColumn); those queries scan and evaluate the
// whole value. Prefix lookups with a recheck are later work (task #24).
//
// Indexes built before prefixes were enforced hold whole values and have
// no PrefixLengths: they keep enforcing whole values and serving lookups
// until REINDEX (ReindexAndAdopt) moves them to prefix keys, which first
// checks that no two rows share a prefix and changes nothing if some do.

// prefixKeyed reports an index whose keys hold column prefixes.
func (idx *IndexDef) prefixKeyed() bool {
	return idx != nil && len(idx.PrefixLengths) > 0
}

// prefixLength is the prefix length idx keys the column with, 0 for the
// whole value.
func (idx *IndexDef) prefixLength(col string) int {
	for i, name := range idx.Columns {
		if i < len(idx.PrefixLengths) && strings.EqualFold(name, col) {
			return idx.PrefixLengths[i]
		}
	}
	return 0
}

// keyPartPrefixLength reads a key part option's prefix length ("(10)",
// "(10) DESC"); 0 when it has none.
func keyPartPrefixLength(opt string) int {
	if !strings.HasPrefix(opt, "(") {
		return 0
	}
	end := strings.IndexByte(opt, ')')
	if end < 0 {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(opt[1:end]))
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// columnTakesPrefix reports a column whose values a key prefix shortens:
// text and binary string types (a declared type MySQL accepts a prefix
// for, or an undeclared TEXT/BLOB column of the embedded API).
func columnTakesPrefix(col *ColumnDef) bool {
	if col == nil {
		return false
	}
	if col.SQLType == "" {
		return strings.EqualFold(col.Type, "TEXT") || strings.EqualFold(col.Type, "BLOB")
	}
	return columnTakesCollation(col) || binaryStringColumn(col)
}

// uniquePrefixLengths gives a new unique index's prefix lengths from its
// key part options (as keyPartOptions left them: a prefix as long as the
// column is gone), or nil when no part of a string column has one.
func uniquePrefixLengths(table *TableDef, cols, options []string) []int {
	if len(options) != len(cols) {
		return nil
	}
	var out []int
	for i, opt := range options {
		n := keyPartPrefixLength(opt)
		if n == 0 || !columnTakesPrefix(columnByName(table, cols[i])) {
			continue
		}
		if out == nil {
			out = make([]int, len(cols))
		}
		out[i] = n
	}
	return out
}

// keyPrefixValue is the first n characters of a text column's value, or
// its first n bytes for a binary column, as text.
func keyPrefixValue(col *ColumnDef, n int, v interface{}) interface{} {
	if v == nil || n <= 0 {
		return v
	}
	var s string
	switch x := v.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		s = ValueToStringKey(v)
	}
	if binaryStringColumn(col) || (col.SQLType == "" && strings.EqualFold(col.Type, "BLOB")) {
		if len(s) > n {
			s = s[:n]
		}
		return s
	}
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	i := 0
	for count := 0; count < n; count++ {
		_, size := utf8.DecodeRuneInString(s[i:])
		i += size
	}
	return s[:i]
}

// prefixKeyText is the value MySQL names in a duplicate key error of a
// prefix-keyed index: the written value's prefix, unfolded.
func prefixKeyText(idx *IndexDef, col *ColumnDef, v interface{}) interface{} {
	if n := idx.prefixLength(col.Name); n > 0 && columnTakesPrefix(col) {
		return keyPrefixValue(col, n, v)
	}
	return v
}

// UniqueIndexKeyMatch returns a predicate matching the rows of table
// whose key in the unique index indexName equals the key of a row with
// the given stored values (by lower-case column name), so an upsert or
// REPLACE finds the row a prefix-keyed index made the new row collide
// with; ok is false for an index that is not prefix-keyed (its columns
// compare as whole values) or a value set without a key.
func (c *Catalog) UniqueIndexKeyMatch(tableName, indexName string, values map[string]interface{}) (query.Expression, bool) {
	c.mu.RLock()
	table := c.tables[tableName]
	idx := c.indexes[indexName]
	c.mu.RUnlock()
	return uniqueKeyMatch(table, idx, values)
}

func uniqueKeyMatch(table *TableDef, idx *IndexDef, values map[string]interface{}) (query.Expression, bool) {
	if table == nil || !idx.prefixKeyed() || !idx.Unique {
		return nil, false
	}
	probe := make([]interface{}, len(table.Columns))
	for _, name := range idx.Columns {
		ci := table.GetColumnIndex(name)
		v, ok := values[strings.ToLower(name)]
		if ci < 0 || !ok || v == nil {
			return nil, false
		}
		probe[ci] = v
	}
	want, ok := buildCompositeIndexKey(table, idx, probe)
	if !ok {
		return nil, false
	}
	return &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
		ctx, isCtx := ev.(*EvalContext)
		if !isCtx || len(ctx.Row) < len(table.Columns) {
			return false, nil
		}
		got, ok := buildCompositeIndexKey(table, idx, ctx.Row)
		return ok && got == want, nil
	}}, true
}

// PrefixKeyedUniqueIndexes lists the names of table's unique indexes
// whose keys hold column prefixes, in MySQL's key order.
func (c *Catalog) PrefixKeyedUniqueIndexes(tableName string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table := c.tables[tableName]
	if table == nil {
		return nil
	}
	var defs []*IndexDef
	for _, idx := range c.indexes {
		if idx != nil && idx.Unique && idx.prefixKeyed() && strings.EqualFold(idx.TableName, tableName) {
			defs = append(defs, idx)
		}
	}
	sortTableIndexes(table, defs)
	names := make([]string, len(defs))
	for i, d := range defs {
		names[i] = d.Name
	}
	return names
}

// legacyPrefixIndex reports a unique index declared with column prefixes
// whose keys hold whole values: built before prefixes were enforced.
func legacyPrefixIndex(table *TableDef, idx *IndexDef) bool {
	return idx != nil && idx.Unique && !idx.prefixKeyed() && !idx.Hidden && !idx.Spatial &&
		uniquePrefixLengths(table, idx.Columns, idx.ColumnOptions) != nil
}

// LegacyUniquePrefixIndexes lists "table.index" for each unique index
// declared with column prefixes that still enforces whole values (built
// before prefixes were enforced); REINDEX of its table moves it to prefix
// keys.
func (c *Catalog) LegacyUniquePrefixIndexes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var out []string
	for _, idx := range c.indexes {
		if t := c.tables[idx.TableName]; t != nil && legacyPrefixIndex(t, idx) {
			out = append(out, idx.TableName+"."+idx.DisplayName())
		}
	}
	sort.Strings(out)
	return out
}

// PrefixKeyCollisionError reports rows that share the prefix a unique
// index is declared with, found before moving the index to prefix keys;
// nothing was changed.
type PrefixKeyCollisionError struct {
	Table, Index string
	Value        string   // the shared prefix, as MySQL names a duplicate entry
	RowKeys      []string // primary keys (row keys) of the rows sharing it
}

func (e *PrefixKeyCollisionError) Error() string {
	return fmt.Sprintf("REINDEX: unique index %s.%s cannot enforce its key prefixes: rows %s share the prefix '%s'; no index was changed (make the values differ within the prefix, then run REINDEX %s again)",
		e.Table, e.Index, strings.Join(e.RowKeys, ", "), e.Value, e.Table)
}

// adoptPrefixKeysHook, when set by a test, is called before each adopted
// index's tree is rewritten; an error aborts the adoption there.
var adoptPrefixKeysHook func(index string) error

// HasLegacyPrefixIndexes reports whether a REINDEX of name (a table, an
// index's table, or every table for "") would move unique indexes from
// whole-value keys to prefix keys (BeginPrefixAdoption).
func (c *Catalog) HasLegacyPrefixIndexes(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	tables, err := c.reindexTablesLocked(name)
	if err != nil {
		return false
	}
	for _, tname := range tables {
		table := c.tables[tname]
		if table == nil {
			continue
		}
		for _, idx := range c.indexes {
			if strings.EqualFold(idx.TableName, tname) && legacyPrefixIndex(table, idx) {
				return true
			}
		}
	}
	return false
}

// PrefixAdoption is an explicit REINDEX moving the unique indexes declared
// with column prefixes but built with whole-value keys (databases written
// before prefixes were enforced) to prefix keys. BeginPrefixAdoption makes
// the change in memory and returns holding forUpdateMu and c.mu
// exclusively, with the apply guard of every table open: no statement,
// commit or read sees the new indexes, or writes against them, until the
// caller has persisted them (Save, FlushTrees, then its journal commit) and
// called Keep, or called Revert after a persistence that did not happen.
type PrefixAdoption struct {
	c        *Catalog
	adopted  []prefixAdoptionStep
	endApply func()
	done     bool
}

type prefixAdoptionStep struct {
	table  *TableDef
	idx    *IndexDef
	before [][2][]byte // the whole-value entries, to put back
	after  [][2][]byte
	prefix []int
}

// BeginPrefixAdoption checks, rebuilds and moves the indexes REINDEX name
// covers: (1) with no index changed, it refuses a table with uncommitted
// writes in another transaction (their index updates carry whole-value
// keys) and rows sharing a prefix (PrefixKeyCollisionError); (2) it runs
// the ordinary rebuild of REINDEX (Reindex) on the current definitions;
// (3) it moves each legacy index, putting back every index already moved
// if one fails. A failure in any step returns with no index moved and the
// locks released. On success the caller must call Keep or Revert.
func (c *Catalog) BeginPrefixAdoption(name string) (*PrefixAdoption, error) {
	// Exclusive against commits validating and applying, as CREATE INDEX:
	// buffered writes carry index keys built for the index's generation.
	unlockDDL := c.lockDDLExclusive()
	c.mu.Lock()
	release := func() {
		c.mu.Unlock()
		unlockDDL()
	}
	tables, err := c.reindexTablesLocked(name)
	if err != nil {
		release()
		return nil, err
	}
	legacy := make(map[string][]*IndexDef)
	for _, tname := range tables {
		table := c.tables[tname]
		if table == nil {
			continue
		}
		var defs []*IndexDef
		for _, idx := range c.indexes {
			if strings.EqualFold(idx.TableName, tname) && legacyPrefixIndex(table, idx) {
				defs = append(defs, idx)
			}
		}
		if len(defs) == 0 {
			continue
		}
		sortTableIndexes(table, defs)
		if c.pendingWritesToTableLocked(table.Name) {
			release()
			return nil, fmt.Errorf("REINDEX: unique index %s.%s cannot move to prefix keys while a transaction has uncommitted writes to the table; commit or roll them back and run REINDEX %s again", table.Name, defs[0].DisplayName(), table.Name)
		}
		trees := c.tableDataTreesLocked(table)
		for _, idx := range defs {
			trial := cloneIndexDef(idx)
			trial.PrefixLengths = uniquePrefixLengths(table, idx.Columns, idx.ColumnOptions)
			entries, err := expectedIndexEntries(table, trial, trees)
			if err == nil {
				err = prefixCollision(table, trial, entries, trees)
			}
			if err != nil {
				release()
				return nil, err
			}
		}
		legacy[tname] = defs
	}

	// Readers looking rows up through the indexes meanwhile retry
	// (catalog_apply_guard.go); the guard stays open until Keep or Revert.
	endApply := c.beginApply([]string{""})
	fail := func(err error) (*PrefixAdoption, error) {
		endApply()
		release()
		return nil, err
	}
	// The ordinary rebuild first, on the definitions as they are: what it
	// changes is no move, and a failure here leaves every index legacy.
	for _, tname := range tables {
		if err := c.rebuildTableIndexesLocked(tname); err != nil {
			return fail(fmt.Errorf("%w; no index was changed", err))
		}
	}
	a := &PrefixAdoption{c: c, endApply: endApply}
	for _, tname := range tables {
		table := c.tables[tname]
		trees := c.tableDataTreesLocked(table)
		for _, idx := range legacy[tname] {
			trial := cloneIndexDef(idx)
			trial.PrefixLengths = uniquePrefixLengths(table, idx.Columns, idx.ColumnOptions)
			after, err := expectedIndexEntries(table, trial, trees)
			if err != nil {
				return fail(fmt.Errorf("REINDEX: %w; no index was changed", err))
			}
			before, err := expectedIndexEntries(table, idx, trees)
			if err != nil {
				return fail(fmt.Errorf("REINDEX: %w; no index was changed", err))
			}
			a.adopted = append(a.adopted, prefixAdoptionStep{table: table, idx: idx, before: before, after: after, prefix: trial.PrefixLengths})
		}
	}
	for i, st := range a.adopted {
		failure := func() error {
			if adoptPrefixKeysHook != nil {
				if err := adoptPrefixKeysHook(st.idx.Name); err != nil {
					return err
				}
			}
			st.idx.PrefixLengths = st.prefix
			if err := c.storeIndexDef(st.idx); err != nil {
				return err
			}
			return c.replaceTreeContentsLocked(c.indexTrees[st.idx.Name], st.after)
		}()
		if failure == nil {
			continue
		}
		// This step may have changed its index too: put back all of them.
		if rerr := a.restoreLocked(i + 1); rerr != nil {
			return fail(fmt.Errorf("REINDEX: moving unique indexes to prefix keys failed: %w; putting them back failed: %v", failure, rerr))
		}
		return fail(fmt.Errorf("REINDEX: moving unique indexes to prefix keys failed, no index was changed: %w", failure))
	}
	return a, nil
}

// restoreLocked puts the first n adopted indexes back to whole-value keys,
// in reverse order.
func (a *PrefixAdoption) restoreLocked(n int) error {
	var first error
	for i := n - 1; i >= 0; i-- {
		st := a.adopted[i]
		st.idx.PrefixLengths = nil
		err := a.c.storeIndexDef(st.idx)
		if err == nil {
			err = a.c.replaceTreeContentsLocked(a.c.indexTrees[st.idx.Name], st.before)
		}
		if err != nil && first == nil {
			first = fmt.Errorf("unique index %s: %w", st.idx.Name, err)
		}
	}
	return first
}

// Adopted names the indexes moved, as "table.index".
func (a *PrefixAdoption) Adopted() []string {
	names := make([]string, len(a.adopted))
	for i, st := range a.adopted {
		names[i] = st.table.Name + "." + st.idx.DisplayName()
	}
	return names
}

// Save writes the catalog, the adopted definitions included, as Save does,
// under the locks the adoption holds.
func (a *PrefixAdoption) Save() error { return a.c.saveLocked() }

// FlushTrees flushes every table and index tree, as FlushTableAndIndexTrees
// does, under the locks the adoption holds.
func (a *PrefixAdoption) FlushTrees() error {
	if err := a.c.flushTableTreesLocked(); err != nil {
		return err
	}
	return a.c.flushIndexTreesLocked()
}

// Keep publishes the moved indexes: statements and commits see them once
// the locks are released. Call it once the change is durable, or when its
// durability cannot be known (the storage then refuses writes).
func (a *PrefixAdoption) Keep() {
	if a.done {
		return
	}
	a.done = true
	for _, st := range a.adopted {
		a.c.noteSchemaChange(st.table.Name)
	}
	if len(a.adopted) > 0 {
		a.c.invalidateSchemaCache()
	}
	a.endApply()
	a.c.mu.Unlock()
	a.c.forUpdateMu.Unlock()
	a.c.ddlMu.Unlock()
}

// Revert puts every moved index back to whole-value keys and releases the
// locks; nobody saw the moved ones. Call it when persisting them failed
// before anything became durable. An error means some index could not be
// put back (the caller must then stop writes).
func (a *PrefixAdoption) Revert() error {
	if a.done {
		return nil
	}
	a.done = true
	err := a.restoreLocked(len(a.adopted))
	a.endApply()
	a.c.mu.Unlock()
	a.c.forUpdateMu.Unlock()
	a.c.ddlMu.Unlock()
	return err
}

// reindexTablesLocked lists the tables Reindex(name) rebuilds.
func (c *Catalog) reindexTablesLocked(name string) ([]string, error) {
	if name == "" {
		tables := make([]string, 0, len(c.tables))
		for t := range c.tables {
			tables = append(tables, t)
		}
		sort.Strings(tables)
		return tables, nil
	}
	if _, ok := c.tables[name]; ok {
		return []string{name}, nil
	}
	if idx, ok := c.indexes[name]; ok {
		return []string{idx.TableName}, nil
	}
	return nil, fmt.Errorf("REINDEX: no table or index named %s", name)
}

// prefixCollision returns a PrefixKeyCollisionError for the first key two
// entries of a unique index share, naming the rows by their primary key
// values (their row keys for a table without one).
func prefixCollision(table *TableDef, idx *IndexDef, entries [][2][]byte, trees []btree.TreeStore) error {
	byKey := make(map[string][]string, len(entries))
	var first string
	for _, e := range entries {
		k := string(e[0])
		byKey[k] = append(byKey[k], string(e[1]))
		if len(byKey[k]) == 2 && first == "" {
			first = k
		}
	}
	if first == "" {
		return nil
	}
	rowKeys := byKey[first]
	sort.Strings(rowKeys)
	value := mysqlIndexKeyValue(first)
	names := make([]string, len(rowKeys))
	for i, rk := range rowKeys {
		names[i] = rk
		row := liveRowAt(table, trees, rk)
		if row == nil {
			continue
		}
		if i == 0 {
			var dup *DuplicateKeyError
			if errors.As(duplicateIndexRowError(table, idx, idx.Name, first, row), &dup) {
				value = dup.Value
			}
		}
		if len(table.PrimaryKey) > 0 {
			var parts []string
			for _, pk := range table.PrimaryKey {
				if ci := table.GetColumnIndex(pk); ci >= 0 && ci < len(row) {
					parts = append(parts, pk+"="+ValueToStringKey(row[ci]))
				}
			}
			names[i] = "(" + strings.Join(parts, ", ") + ")"
		}
	}
	return &PrefixKeyCollisionError{Table: table.Name, Index: idx.DisplayName(), Value: value, RowKeys: names}
}

// liveRowAt reads the live row stored under rowKey in one of trees.
func liveRowAt(table *TableDef, trees []btree.TreeStore, rowKey string) []interface{} {
	for _, tree := range trees {
		data, err := tree.Get([]byte(rowKey))
		if err != nil {
			continue
		}
		if row, live, err := decodeLiveRow(data, len(table.Columns)); err == nil && live {
			return row
		}
	}
	return nil
}
