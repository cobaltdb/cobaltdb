package catalog

import (
	"math"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ORDER BY <integer primary key> [DESC] LIMIT n: "the latest N rows" and
// keyset pagination. It read and sorted the whole table (100 ms on 100,000
// rows for ORDER BY id DESC LIMIT 3). orderedPKCandidates walks the table
// tree's sorted keys from the matching end, evaluating the WHERE on each
// row, until it has the n+offset rows the query needs; the normal path then
// reads, sorts and limits just those.

// maxOrderedPKRows bounds n+offset for this path.
const maxOrderedPKRows = 100000

func (c *Catalog) orderedPKCandidates(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) ([]string, bool) {
	col, desc, want, ok := c.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok || len(table.PrimaryKey) != 1 || col.Type != "INTEGER" || !strings.EqualFold(col.Name, table.PrimaryKey[0]) {
		return nil, false
	}
	tree, ok := c.tableTreeForRead(table.Name, c.tableTrees[table.Name]).(keyPager)
	if !ok {
		return nil, false
	}
	// Zero-padded integer keys sort numerically only when none is negative;
	// a negative key sorts before every other, so the first key tells.
	if first, err := tree.KeysPage("", 1, false); err != nil || (len(first) == 1 && strings.Contains(first[0], "-")) {
		return nil, false
	}
	return c.walkTableKeys(table, stmt, args, tree, desc, want, tree.Size()/2)
}

// keyPager is a table tree that lists its keys in order, page by page.
type keyPager interface {
	KeysPage(from string, n int, desc bool) ([]string, error)
	Get(key []byte) ([]byte, error)
	Size() int
}

// walkTableKeys walks the table tree's sorted keys (from the end when
// desc), evaluating the WHERE on each row, until want rows match; ok is
// false when it read limit rows without enough (the caller's full scan is
// then about as cheap).
func (c *Catalog) walkTableKeys(table *TableDef, stmt *query.SelectStmt, args []interface{}, tree keyPager, desc bool, want, limit int) ([]string, bool) {
	batch := want * 2
	if batch < 64 {
		batch = 64
	}
	var out []string
	scanned := 0
	from := ""
	var dec *prunedRowDecoder // only the columns the WHERE can read
	for len(out) < want {
		keys, err := tree.KeysPage(from, batch, desc)
		if err != nil {
			return nil, false
		}
		if len(keys) == 0 {
			break
		}
		for _, k := range keys {
			scanned++
			value, err := tree.Get([]byte(k))
			if err != nil {
				continue // deleted since it was listed
			}
			if stmt.Where == nil && !bytesContainDeletedAt(value) {
				out = append(out, k)
			} else {
				// Deleted rows stay in the tree as tombstones.
				if dec == nil {
					dec = newPrunedRowDecoder(len(table.Columns), c.scanReadColumns(stmt, table, nil))
				}
				vrow, err := dec.decode(value)
				if err != nil {
					return nil, false
				}
				row, live := vrow.Data, vrow.Version.DeletedAt <= 0
				matched := live
				if live && stmt.Where != nil {
					if matched, err = evaluateWhere(c, row, table.Columns, stmt.Where, args); err != nil {
						return nil, false
					}
				}
				if matched {
					out = append(out, k)
				}
			}
			if len(out) >= want {
				break
			}
		}
		if scanned > limit && len(out) < want {
			return nil, false
		}
		from = keys[len(keys)-1]
		if batch < 4096 {
			batch *= 2
		}
	}
	return out, true
}

// orderedLimitShape recognizes SELECT ... [WHERE ...] ORDER BY <column>
// [DESC] LIMIT n [OFFSET m] over one table, without grouping, DISTINCT,
// windows, aggregates or RLS, and with no pending writes of the
// transaction to the table. want is n+m.
func (c *Catalog) orderedLimitShape(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) (col *ColumnDef, desc bool, want int, ok bool) {
	if stmt.From == nil || stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil || len(stmt.Joins) > 0 ||
		stmt.AsOf != nil || len(stmt.GroupBy) > 0 || stmt.Having != nil || stmt.Distinct || hasWindowFuncs ||
		len(stmt.OrderBy) != 1 || stmt.Limit == nil || table.Partition != nil ||
		c.enableRLS { // callers hold c.mu

		return nil, false, 0, false
	}
	for _, col := range stmt.Columns {
		var aggs []*query.FunctionCall
		collectAggregatesFromExpr(col, &aggs)
		if len(aggs) > 0 {
			return nil, false, 0, false
		}
	}
	ob := stmt.OrderBy[0]
	var name string
	switch e := ob.Expr.(type) {
	case *query.Identifier:
		name = e.Name
		if selectItemAliases(stmt, name) {
			return nil, false, 0, false // the sort key is the select item (#96)
		}
	case *query.QualifiedIdentifier:
		if !strings.EqualFold(e.Table, table.Name) && !strings.EqualFold(e.Table, stmt.From.Alias) {
			return nil, false, 0, false
		}
		name = e.Column
	default:
		return nil, false, 0, false
	}
	if col = columnByName(table, name); col == nil {
		return nil, false, 0, false
	}
	for _, e := range []query.Expression{stmt.Limit, stmt.Offset} {
		if e == nil {
			continue
		}
		v, err := evaluateExpression(c, nil, nil, e, args)
		n, ok := toInt(v)
		if err != nil || !ok || n < 0 {
			return nil, false, 0, false
		}
		want += n
	}
	if want <= 0 || want > maxOrderedPKRows {
		return nil, false, 0, false
	}
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		if _, has := ts.getPendingWriteMap()[table.Name]; has {
			return nil, false, 0, false // its rows are not in the trees yet
		}
	}
	return col, ob.Desc, want, true
}

// preferOrderedWalk reports whether an ORDER BY ... LIMIT walk should
// replace an index lookup's candidates: the walk reads about
// want * rows / candidates rows before it has want matches, the lookup
// reads and sorts all candidates. Both give the same rows (the walk
// evaluates the WHERE on each), so this only chooses the cheaper one.
func (c *Catalog) preferOrderedWalk(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool, candidates int) bool {
	if candidates < 1024 || stmt.Limit == nil || len(stmt.OrderBy) != 1 {
		return false
	}
	_, _, want, ok := c.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok {
		return false
	}
	tree, ok := c.tableTrees[table.Name]
	if !ok {
		return false
	}
	return int64(candidates)*int64(candidates) > int64(want)*int64(tree.Size())*4
}

// orderedWalkBeforeLookup serves `WHERE col = v ORDER BY o LIMIT n` by an
// ordered walk when col's index holds so many entries for v that walking
// is cheaper (preferOrderedWalk's estimate), counting the entries only up
// to the number that decides it: listing them all cost most of the time
// (66,000 matches of 200,000 rows: 33 ms of a 33 ms query).
func (c *Catalog) orderedWalkBeforeLookup(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) ([]string, bool) {
	if stmt.Limit == nil || len(stmt.OrderBy) != 1 {
		return nil, false
	}
	_, _, want, ok := c.orderedLimitShape(table, stmt, args, hasWindowFuncs)
	if !ok {
		return nil, false
	}
	tree, ok := c.tableTrees[table.Name]
	if !ok {
		return nil, false
	}
	where := unqualifyIndexExpr(stmt.Where, table.Name, []string{stmt.From.Alias})
	idxName, colName, val := c.findUsableIndexWithArgs(table.Name, where, args)
	if idxName == "" || idxName == "__PK__" || val == nil {
		return nil, false
	}
	coerced, ok := c.coerceIndexSearchValue(table.Name, colName, val)
	if !ok {
		return nil, false
	}
	need := int(math.Sqrt(float64(want)*float64(tree.Size())*4)) + 1
	if need < 1024 {
		need = 1024
	}
	if !c.indexValueHasAtLeast(idxName, coerced, need) {
		return nil, false
	}
	if keys, ok := c.orderedPKCandidates(table, stmt, args, hasWindowFuncs); ok {
		return keys, true
	}
	return c.orderedIndexCandidates(table, stmt, args, hasWindowFuncs)
}

// indexValueHasAtLeast reports whether index idxName holds n or more
// entries for the value, reading at most n of them.
func (c *Catalog) indexValueHasAtLeast(idxName string, value interface{}, n int) bool {
	idxDef, ok := c.indexes[idxName]
	if !ok || (idxDef.Unique && len(idxDef.Columns) == 1) {
		return false // one row at most
	}
	idxTree, ok := c.indexTrees[idxName]
	if !ok {
		return false
	}
	var firstCol *ColumnDef
	if t := c.tables[idxDef.TableName]; t != nil && len(idxDef.Columns) > 0 {
		firstCol = columnByName(t, idxDef.Columns[0])
	}
	indexKey := indexColumnKey(idxDef, firstCol, value)
	// The sorted key set lists n keys without copying and sorting the
	// value's whole range (Scan does both).
	ranged, ok := idxTree.(interface {
		KeysInRange(start, end []byte, limit int) ([]string, bool, error)
	})
	if !ok {
		return false
	}
	// ok is false when the range holds more than n keys.
	keys, ok, err := ranged.KeysInRange([]byte(indexKey+"\x00"), []byte(indexKey+"\x00\xff"), n)
	return err == nil && (!ok || len(keys) >= n)
}

// maxPagedLimitWalk is the largest LIMIT + OFFSET without WHERE that
// walks a paged tree's keys (unorderedLimitCandidates): past it the scan
// is faster (LIMIT 20 OFFSET 1000: 3.6 ms walking, 1.6 ms scanning).
const maxPagedLimitWalk = 256

// unorderedLimitCandidates serves SELECT ... [WHERE ...] LIMIT n [OFFSET m]
// without ORDER BY: an unordered scan returns rows in key order, so
// walking the sorted keys from the start until n+m rows match gives the
// same rows. The scan read (and copied and sorted) the whole table first:
// `SELECT * FROM t LIMIT 1` took 16 ms on 80,000 rows, as admin tools'
// table browsing and previews pay on every page.
func (c *Catalog) unorderedLimitCandidates(table *TableDef, stmt *query.SelectStmt, args []interface{}, hasWindowFuncs bool) ([]string, bool) {
	if len(stmt.OrderBy) != 0 || stmt.Limit == nil {
		return nil, false
	}
	// orderedLimitShape's checks, for a statement without ORDER BY.
	probe := *stmt
	probe.OrderBy = []*query.OrderByExpr{{Expr: &query.Identifier{Name: table.Columns[0].Name}}}
	_, _, want, ok := c.orderedLimitShape(table, &probe, args, hasWindowFuncs)
	if !ok || stmt.CalcFoundRows {
		return nil, false
	}
	if bt, isBT := c.tableTrees[table.Name].(*btree.BTree); isBT && bt.IsPaged() && (stmt.Where != nil || want > maxPagedLimitWalk) {
		// A paged tree's scan reads a batch at a time and stops at the
		// LIMIT, decoding only the columns read; the walk looks each key
		// up and decodes the matches twice: `WHERE a = 7 LIMIT 5` took
		// 0.86 ms walking and 0.35 ms scanning, and a WHERE matching
		// fewer rows than wanted walked half the table, then scanned it.
		return nil, false
	}
	tree, ok := c.tableTreeForRead(table.Name, c.tableTrees[table.Name]).(keyPager)
	if !ok {
		return nil, false
	}
	// A WHERE that rarely matches would make the walk read much of the
	// table before the scan does it again: give up after 64 rows per row
	// wanted (at least 4,096).
	limit := want * 64
	if limit < 4096 {
		limit = 4096
	}
	if half := tree.Size() / 2; limit > half {
		limit = half
	}
	return c.walkTableKeys(table, stmt, args, tree, false, want, limit)
}

// selectItemAliases reports whether a select item of stmt other than a
// reference to the column name itself is named name: a bare ORDER BY name
// then sorts by that item (SELECT -id AS v ... ORDER BY v), never by the
// table's column v (#96).
func selectItemAliases(stmt *query.SelectStmt, name string) bool {
	for _, col := range stmt.Columns {
		ae, ok := col.(*query.AliasExpr)
		if !ok || !strings.EqualFold(ae.Alias, name) {
			continue
		}
		switch e := ae.Expr.(type) {
		case *query.Identifier:
			if strings.EqualFold(e.Name, name) {
				continue
			}
		case *query.QualifiedIdentifier:
			if strings.EqualFold(e.Column, name) {
				continue
			}
		}
		return true
	}
	return false
}
