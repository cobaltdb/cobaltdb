package catalog

import (
	"strings"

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
	tree, ok := c.tableTreeForRead(table.Name, c.tableTrees[table.Name]).(interface {
		KeysPage(from string, n int, desc bool) ([]string, error)
		Get(key []byte) ([]byte, error)
		Size() int
	})
	if !ok {
		return nil, false
	}
	// Zero-padded integer keys sort numerically only when none is negative;
	// a negative key sorts before every other, so the first key tells.
	if first, err := tree.KeysPage("", 1, false); err != nil || (len(first) == 1 && strings.Contains(first[0], "-")) {
		return nil, false
	}
	batch := want * 2
	if batch < 64 {
		batch = 64
	}
	limit := tree.Size() / 2 // past this, the full scan is as cheap
	var out []string
	scanned := 0
	from := ""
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
				row, live, err := decodeLiveRow(value, len(table.Columns))
				if err != nil {
					return nil, false
				}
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
	if ts := c.getCurrentTxn(); ts != nil && len(ts.pendingWrites) > 0 {
		if _, has := ts.getPendingWriteMap()[table.Name]; has {
			return nil, false, 0, false // its rows are not in the trees yet
		}
	}
	return col, ob.Desc, want, true
}
