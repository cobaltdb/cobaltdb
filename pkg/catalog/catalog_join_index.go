package catalog

import (
	"fmt"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Indexed joins. A JOIN read both tables in full and hash-joined them, so
// `SELECT ... FROM o JOIN c ON c.id = o.cid WHERE o.id = 77` (what an ORM's
// select_related sends) took 190 ms on 100,000 rows instead of
// microseconds. Two restrictions now apply before the join passes, which
// are unchanged and still evaluate the ON and WHERE conditions:
//   - the main table's rows come from its indexes when the WHERE has a
//     usable shape for it (joinMainRowsByIndex), as for a single-table
//     SELECT;
//   - an INNER or LEFT JOIN of a base table reads only the rows whose
//     column equals, through its primary key or an index, the value an ON
//     equality gives for some left row (joinRowsByIndex). RIGHT and FULL
//     joins must also return the unmatched right rows, so they read the
//     whole table.

// ScanCounts returns MySQL's Select_scan (SELECTs and joins that read
// their first table in full) and Select_full_join (joins that read a joined
// base table in full, not through an index) status counters.
func (c *Catalog) ScanCounts() (selectScan, selectFullJoin int64) {
	return c.selectScans.Load(), c.selectFullJoins.Load()
}

// maxIndexedJoinLeftRows bounds the left rows an indexed join looks up one
// by one; with more, reading the joined table once is cheaper.
const maxIndexedJoinLeftRows = 20000

// joinBaseTable returns the base table a FROM or JOIN reference names, or
// nil for derived tables, CTE results, views, materialized views, foreign
// and partitioned tables.
func (c *Catalog) joinBaseTable(ref *query.TableRef) *TableDef {
	if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil {
		return nil
	}
	if _, ok := c.lookupCTEResult(ref.Name); ok {
		return nil
	}
	if _, err := c.getViewLocked(ref.Name); err == nil {
		return nil
	}
	if _, err := c.getMaterializedViewLocked(ref.Name); err == nil {
		return nil
	}
	t, err := c.getTableLocked(ref.Name)
	if err != nil || t.Partition != nil || t.Type == "foreign" {
		return nil
	}
	if _, ok := c.tableTrees[t.Name]; !ok {
		return nil
	}
	return t
}

// joinMainRowsByIndex returns the main table's live rows that its indexes
// give for stmt's WHERE (RLS applied); ok is false when the WHERE has no
// usable shape for it.
func (c *Catalog) joinMainRowsByIndex(stmt *query.SelectStmt, args []interface{}) ([]ColumnDef, [][]interface{}, bool, error) {
	if stmt.AsOf != nil {
		return nil, nil, false, nil
	}
	// LIMIT 0 (a COM_STMT_PREPARE probe) needs the columns only; with no
	// main rows, INNER and LEFT joins read nothing either.
	if c.limitIsZero(stmt, args) {
		if table := c.joinBaseTable(stmt.From); table != nil {
			return table.Columns, nil, true, nil
		}
	}
	if stmt.Where == nil {
		return nil, nil, false, nil
	}
	table := c.joinBaseTable(stmt.From)
	if table == nil {
		return nil, nil, false, nil
	}
	keys, ok, err := c.useIndexForQueryWithArgs(table.Name, stmt.Where, args, stmt.From.Alias)
	if err != nil || !ok {
		return nil, nil, false, err
	}
	rows, err := c.liveRowsByKeys(table, keys)
	if err != nil {
		return nil, nil, false, err
	}
	return table.Columns, rows, true, nil
}

// joinRowsByIndex returns the rows of join's table that can match a left
// row through an equality of the ON condition, read through the joined
// table's primary key or an index; ok is false when the join cannot be
// served that way.
func (c *Catalog) joinRowsByIndex(join *query.JoinClause, left [][]interface{}, leftCols []ColumnDef, args []interface{}) ([]ColumnDef, [][]interface{}, bool, error) {
	if join.Condition == nil || join.Natural || len(join.Using) > 0 || len(left) > maxIndexedJoinLeftRows ||
		join.Type == query.TokenRight || join.Type == query.TokenFull || join.Type == query.TokenCross {
		return nil, nil, false, nil
	}
	table := c.joinBaseTable(join.Table)
	if table == nil {
		return nil, nil, false, nil
	}
	if len(left) == 0 { // an INNER or LEFT join of no rows matches nothing
		return table.Columns, nil, true, nil
	}
	alias := join.Table.Name
	if join.Table.Alias != "" {
		alias = join.Table.Alias
	}
	for _, conj := range andConjuncts(join.Condition) {
		col, other, found := joinEquality(conj, alias, table)
		if !found || c.indexForColumn(table.Name, col) == "" {
			continue
		}
		seen := map[string]bool{}
		var vals []interface{}
		for _, row := range left {
			v, err := evaluateExpression(c, row, leftCols, other, args)
			if err != nil {
				return nil, nil, false, nil // let the join report it
			}
			if v == nil {
				continue
			}
			if k := typeTaggedKey(v); !seen[k] {
				seen[k] = true
				vals = append(vals, v)
			}
		}
		keys, ok, err := c.indexLookupValues(table.Name, col, vals)
		if err != nil {
			return nil, nil, false, err
		}
		if !ok {
			continue
		}
		// The index trees learn a transaction's writes at COMMIT.
		if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
			for k := range ts.getPendingWriteMap()[table.Name] {
				keys = append(keys, k)
			}
		}
		rows, err := c.liveRowsByKeys(table, sortedUniqueKeys(keys))
		if err != nil {
			return nil, nil, false, err
		}
		return table.Columns, rows, true, nil
	}
	return nil, nil, false, nil
}

// liveRowsByKeys reads the live rows of keys (in key order) through the
// transaction's pending writes and applies RLS.
func (c *Catalog) liveRowsByKeys(table *TableDef, keys []string) ([][]interface{}, error) {
	tree := c.tableTrees[table.Name]
	var pending map[string]PendingWrite
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		pending = ts.getPendingWriteMap()[table.Name]
	}
	if !sort.StringsAreSorted(keys) {
		keys = sortedUniqueKeys(append([]string(nil), keys...))
	}
	rows := make([][]interface{}, 0, len(keys))
	for _, k := range keys {
		value, err := tree.Get([]byte(k))
		if pw, ok := pending[k]; ok {
			value, err = pw.Value, nil
		}
		if err != nil || value == nil {
			continue
		}
		row, live, err := decodeLiveRow(value, len(table.Columns))
		if err != nil {
			return nil, fmt.Errorf("select: failed to decode row in table %s: %w", table.Name, err)
		}
		if live {
			rows = append(rows, row)
		}
	}
	return c.filterRowsForSelectRLSLocked(c.rlsCtx, table.Name, table.Columns, rows)
}

// andConjuncts splits an AND chain.
func andConjuncts(e query.Expression) []query.Expression {
	if b, ok := e.(*query.BinaryExpr); ok && b.Operator == query.TokenAnd {
		return append(andConjuncts(b.Left), andConjuncts(b.Right)...)
	}
	return []query.Expression{e}
}

// joinEquality recognizes alias.col = <expr of the left tables> (either
// way round) and returns col and the other side.
func joinEquality(e query.Expression, alias string, table *TableDef) (string, query.Expression, bool) {
	b, ok := e.(*query.BinaryExpr)
	if !ok || b.Operator != query.TokenEq {
		return "", nil, false
	}
	for _, pair := range [2][2]query.Expression{{b.Left, b.Right}, {b.Right, b.Left}} {
		q, ok := pair[0].(*query.QualifiedIdentifier)
		if !ok || !strings.EqualFold(q.Table, alias) || columnByName(table, q.Column) == nil {
			continue
		}
		if leftSideOnly(pair[1], alias) {
			return columnByName(table, q.Column).Name, pair[1], true
		}
	}
	return "", nil, false
}

// leftSideOnly reports whether e is a column of another table, a literal
// or a placeholder: something each left row gives a value for.
func leftSideOnly(e query.Expression, alias string) bool {
	switch x := e.(type) {
	case *query.QualifiedIdentifier:
		return !strings.EqualFold(x.Table, alias)
	case *query.NumberLiteral, *query.StringLiteral, *query.PlaceholderExpr:
		return true
	}
	return false
}
