package catalog

import (
	"sort"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// maxOrderedCandidates bounds the index candidates orderIndexCandidates
// puts in index order: each costs a read of its row before the scan reads
// it again.
const maxOrderedCandidates = 10000

// orderIndexCandidates puts a table's index candidates (row keys, in key
// order) in the order MySQL's range read of the secondary index gives
// them: by the index's column values, under their collations, then by row
// key. `WHERE g IN (-1, 1)` read through g's index came back, and summed
// its DOUBLEs, in primary key order. One value of a one-column index is
// already in key order, primary key lookups read the key order, and an OR
// over several indexes is MySQL's index merge, which returns rows by key
// too. Only MySQL protocol sessions follow it, as for the covering index
// order (catalog_covering_order.go). tree is the scan's tree (the
// transaction's pending writes win).
func (c *Catalog) orderIndexCandidates(table *TableDef, stmt *query.SelectStmt, args []interface{}, keys []string, tree btree.TreeStore) []string {
	var pending map[string]*pendingTreeWrites
	if ts := c.getCurrentTxn(); ts != nil && ts.pendingLen() > 0 {
		pending = ts.getPendingWriteMap()
	}
	return c.orderIndexCandidatesBy(table, stmt, args, keys, func(k string) []byte {
		if pw, ok := pending[table.Name].get(k); ok {
			return pw.Value
		}
		if got, err := tree.Get([]byte(k)); err == nil {
			return got
		}
		return nil
	})
}

// orderIndexCandidatesBy is orderIndexCandidates reading each candidate's
// stored row through get.
func (c *Catalog) orderIndexCandidatesBy(table *TableDef, stmt *query.SelectStmt, args []interface{}, keys []string, get func(string) []byte) []string {
	if len(keys) < 2 || len(keys) > maxOrderedCandidates || stmt.Where == nil || table.Partition != nil || !indexOrderedCandidates.Load() || !updateSetSequential() {
		return keys
	}
	cols, desc := c.candidateIndexColumns(table, stmt, args)
	if len(cols) == 0 {
		return keys
	}
	folds := make([]foldKind, len(cols))
	for i, ci := range cols {
		folds[i] = columnFoldKind(&table.Columns[ci])
	}
	type placed struct {
		key  string
		vals []interface{}
	}
	out := make([]placed, len(keys))
	for i, k := range keys {
		out[i].key = k
		value := get(k)
		if value == nil {
			continue
		}
		row, live, err := decodeLiveRow(value, len(table.Columns))
		if err != nil || !live {
			continue
		}
		vals := make([]interface{}, len(cols))
		for j, ci := range cols {
			if ci < len(row) {
				vals[j] = folds[j].fold(detachValue(row[ci]))
			}
		}
		out[i].vals = vals
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i].vals, out[j].vals
		if a != nil && b != nil {
			for n := range a {
				if cmp := compareValues(a[n], b[n]); cmp != 0 {
					return cmp < 0 != desc[n]
				}
			}
		}
		return out[i].key < out[j].key
	})
	for i := range out {
		keys[i] = out[i].key
	}
	return keys
}

// candidateIndexColumns names the columns (positions) of the secondary
// index a lookup of stmt's WHERE reads several values or a range of, in
// the index's order, with their DESC key parts; nil when the lookup reads key order (a primary key,
// one value of a one-column index, an index merge) or an ENUM/SET or
// expression column orders the index. One value of a composite index
// reads its rows in the order of the other columns.
func (c *Catalog) candidateIndexColumns(table *TableDef, stmt *query.SelectStmt, args []interface{}) ([]int, []bool) {
	alias := ""
	if stmt.From != nil {
		alias = stmt.From.Alias
	}
	where := unqualifyIndexExpr(stmt.Where, table.Name, []string{alias})
	var idxName string
	point := false
	if name, _, _ := c.compositePrefixIndex(table.Name, where, args); name != "" {
		idxName = name
	} else if name, _, _ := c.findUsableIndexWithArgs(table.Name, where, args); name != "" {
		idxName, point = name, true
	} else if col, ranges := c.whereLookupRanges(table, where, args); col >= 0 {
		name := table.Columns[col].Name
		if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], name) {
			return nil, nil
		}
		point = len(ranges) == 1 && ranges[0].lo != nil && ranges[0].hi != nil && compareValues(ranges[0].lo, ranges[0].hi) == 0
		idxName = c.lookupIndexFor(table.Name, name)
		if c.primaryKeyRangeCheaper(table, stmt, where, name, args) {
			return nil, nil // MySQL reads the primary key's range
		}
	} else if col := c.likeLookupColumn(table, where, args); col >= 0 {
		idxName = c.lookupIndexFor(table.Name, table.Columns[col].Name)
	} else if col := c.orLookupColumn(table, where, args); col >= 0 {
		idxName = c.lookupIndexFor(table.Name, table.Columns[col].Name)
	}
	idx := c.indexes[idxName]
	if idx == nil || idx.TableName != table.Name || point && len(idx.Columns) < 2 {
		return nil, nil // one value of a one-column index: key order
	}
	if stmt.From != nil && hintsExcludeIndex(stmt.From.IndexHints, idx.DisplayName()) {
		return nil, nil // MySQL reads the table, or another index
	}
	cols := make([]int, 0, len(idx.Columns))
	desc := make([]bool, 0, len(idx.Columns))
	for i, name := range idx.Columns {
		ci := table.GetColumnIndex(name)
		if ci < 0 {
			return nil, nil
		}
		t := strings.ToUpper(table.Columns[ci].SQLType)
		if strings.HasPrefix(t, "ENUM") || strings.HasPrefix(t, "SET") {
			return nil, nil
		}
		cols = append(cols, ci)
		desc = append(desc, idx.partDesc(i))
	}
	return cols, desc
}

// indexOrderedCandidates turns orderIndexCandidates on (tests compare it
// with key order through SetIndexOrderedCandidates).
var indexOrderedCandidates atomic.Bool

func init() { indexOrderedCandidates.Store(true) }

// SetIndexOrderedCandidates turns index-order candidates on or off and
// returns the previous setting.
func SetIndexOrderedCandidates(on bool) bool { return indexOrderedCandidates.Swap(on) }

// hintsExcludeIndex reports whether a table's MySQL index hints keep its
// row reads off the index shown as name: an IGNORE INDEX naming it, or
// USE/FORCE INDEX hints (for row reads: no FOR, or FOR JOIN) none of
// which names it.
func hintsExcludeIndex(hints []query.IndexHintClause, name string) bool {
	allowed, restricted := false, false
	for _, h := range hints {
		if h.For != "" && h.For != "JOIN" {
			continue
		}
		named := false
		for _, n := range h.Names {
			if strings.EqualFold(n, name) {
				named = true
			}
		}
		switch h.Kind {
		case "IGNORE":
			if named {
				return true
			}
		default:
			restricted = true
			allowed = allowed || named
		}
	}
	return restricted && !allowed
}

// likeLookupColumn is the column (position) of a top-level `col LIKE
// 'prefix%'` conjunct an index serves as a range (likePrefixKeys'
// shape), or -1.
func (c *Catalog) likeLookupColumn(table *TableDef, where query.Expression, args []interface{}) int {
	for _, cj := range andConjuncts(where) {
		like, ok := cj.(*query.LikeExpr)
		if !ok || like.Not || like.Escape != nil {
			continue
		}
		ident, ok := like.Expr.(*query.Identifier)
		if !ok {
			continue
		}
		pattern, ok := c.extractLiteralValue(like.Pattern, args).(string)
		if !ok || strings.IndexAny(pattern, "%_\\") <= 0 {
			continue
		}
		ci := table.GetColumnIndex(ident.Name)
		if ci < 0 || table.Columns[ci].Type != "TEXT" || c.lookupIndexFor(table.Name, table.Columns[ci].Name) == "" {
			continue
		}
		return ci
	}
	return -1
}

// primaryKeyRangeCheaper reports whether a WHERE that bounds the single
// primary key besides column reads no more rows through the key's range
// than through column's index: MySQL then reads the range (`a IN (1, 2,
// 3) AND id < 4` in key order), a primary key row costing less than a
// secondary index's. Counted on tables up to 100,000 rows only.
func (c *Catalog) primaryKeyRangeCheaper(table *TableDef, stmt *query.SelectStmt, where query.Expression, column string, args []interface{}) bool {
	if len(table.PrimaryKey) != 1 {
		return false
	}
	var colConj query.Expression
	pkBound := false
	for _, cj := range andConjuncts(where) {
		name, _, ok := c.conjunctRanges(cj, args)
		switch {
		case !ok:
		case strings.EqualFold(name, table.PrimaryKey[0]):
			pkBound = true
		case strings.EqualFold(name, column) && colConj == nil:
			colConj = cj
		}
	}
	if !pkBound || colConj == nil {
		return false
	}
	if tree, ok := c.tableTrees[table.Name]; !ok || tree.Size() > 100000 {
		return false
	}
	pkRows, ok := c.pkRangeRows(table, stmt, args)
	if !ok {
		return false
	}
	keys, ok, err := c.indexKeysForWhere(table.Name, colConj, args)
	return err == nil && ok && pkRows <= int64(len(keys))
}

// orLookupColumn is the indexed column (position) every side of a
// top-level OR conjunct bounds (`a IN (3, 2) OR a = 1 AND b = 2`, a range
// read of a's index), or -1; the primary key reads key order.
func (c *Catalog) orLookupColumn(table *TableDef, where query.Expression, args []interface{}) int {
	for _, cj := range andConjuncts(where) {
		b, ok := cj.(*query.BinaryExpr)
		if !ok || b.Operator != query.TokenOr {
			continue
		}
		var common map[string]bool
		for _, side := range orSides(b) {
			cols := map[string]bool{}
			for _, part := range andConjuncts(side) {
				if name, _, ok := c.conjunctRanges(part, args); ok {
					cols[strings.ToLower(name)] = true
				}
			}
			if common == nil {
				common = cols
				continue
			}
			for k := range common {
				if !cols[k] {
					delete(common, k)
				}
			}
		}
		for i := range table.Columns {
			name := table.Columns[i].Name
			if !common[strings.ToLower(name)] {
				continue
			}
			if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], name) {
				return -1
			}
			if c.lookupIndexFor(table.Name, name) != "" {
				return i
			}
		}
	}
	return -1
}

// orSides flattens an OR into its sides.
func orSides(e query.Expression) []query.Expression {
	if b, ok := e.(*query.BinaryExpr); ok && b.Operator == query.TokenOr {
		return append(orSides(b.Left), orSides(b.Right)...)
	}
	return []query.Expression{e}
}
