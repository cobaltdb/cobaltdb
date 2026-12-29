package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// materializedGroupInput is rows, a materialized derived table's result
// (a derived query MySQL does not merge: DISTINCT, LIMIT, GROUP BY, a set
// operation), in the order MySQL's filesort by the outer query's GROUP BY
// key leaves them when it groups them by sorting (sortBasedAggregates:
// GROUP_CONCAT, DISTINCT aggregates). MySQL reads the temporary table in
// the derived result's order and sorts it like a table scan
// (groupFilesortPlan), so each group's GROUP_CONCAT lists its rows in
// that sort's order (std::sort: unstable past 16 rows). Only MySQL
// sessions follow it; rows is returned unchanged otherwise.
func materializedGroupInput(stmt *query.SelectStmt, rows [][]interface{}, columns []ColumnDef) [][]interface{} {
	if filesortTiesOff || !updateSetSequential() || len(rows) < 2 || stmt.From == nil || len(stmt.Joins) > 0 ||
		len(stmt.GroupBy) == 0 || stmt.Rollup || !sortBasedAggregates(stmt) {
		return rows
	}
	if stmt.From.Subquery == nil && stmt.From.SubqueryStmt == nil {
		return rows // a view: MySQL may merge it
	}
	if orderedDerivedSelect(stmt.From) != nil {
		return rows // merged into the outer query: its table is read
	}
	alias := stmt.From.Alias
	keyCols := make([]int, len(stmt.GroupBy))
	varlen := int8(0)
	for i, g := range stmt.GroupBy {
		name := ""
		switch x := g.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			if alias == "" || strings.EqualFold(x.Table, alias) {
				name = x.Column
			}
		}
		keyCols[i] = -1
		for j := range columns {
			if name != "" && strings.EqualFold(columns[j].Name, name) {
				keyCols[i] = j
				break
			}
		}
		if keyCols[i] < 0 {
			return rows
		}
		for _, r := range rows {
			if _, ok := r[keyCols[i]].(int64); !ok && r[keyCols[i]] != nil {
				varlen = -1
				break
			}
		}
	}
	desc := groupSortDesc(stmt)
	folds := make([]foldKind, len(keyCols))
	for i, j := range keyCols {
		folds[i] = columnFoldKind(&columns[j])
	}
	keys := make([][]interface{}, len(rows))
	for n, r := range rows {
		k := make([]interface{}, len(keyCols))
		for i, j := range keyCols {
			if j < len(r) {
				k[i] = r[j]
				if folds[i].on() && k[i] != nil {
					k[i] = folds[i].fold(k[i])
				}
			}
		}
		keys[n] = k
	}
	less := func(a, b int) bool {
		ka, kb := keys[a], keys[b]
		for i := range ka {
			if cmp := compareValues(ka[i], kb[i]); cmp != 0 {
				return (cmp < 0) != (i < len(desc) && desc[i])
			}
		}
		return false
	}
	plan := &filesortPlan{maxRows: -1, varlen: varlen}
	idx, ok := plan.order(len(rows), less)
	if !ok || len(idx) != len(rows) {
		return rows
	}
	out := make([][]interface{}, len(rows))
	for n, j := range idx {
		out[n] = rows[j]
	}
	return out
}
