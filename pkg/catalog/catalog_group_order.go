package catalog

import (
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL 8.4 returns the groups of a GROUP BY without ORDER BY in the
// order its plan produces them: a temporary table keeps the order groups
// first appear in, but a sort-based grouping (GROUP_CONCAT, JSON_ARRAYAGG,
// JSON_OBJECTAGG or a DISTINCT aggregate) and a grouping that reads an
// index on the grouped columns return them sorted by the group key, NULL
// first. Applications written against MySQL read `SELECT user_id,
// GROUP_CONCAT(tag) ... GROUP BY user_id` in key order; groups came back
// in table order.

// sortedGroupOrder is groupOrder sorted by group key when MySQL's plan
// for stmt sorts the groups (see above), else groupOrder itself.
func (c *Catalog) sortedGroupOrder(table *TableDef, stmt *query.SelectStmt, args []interface{}, specs []groupBySpec, groups map[string][][]interface{}, groupOrder []string) []string {
	if len(groupOrder) < 2 || len(stmt.OrderBy) > 0 || stmt.Rollup || !c.groupsComeSorted(table, stmt, specs) {
		return groupOrder
	}
	keys := make(map[string][]interface{}, len(groupOrder))
	for _, gk := range groupOrder {
		rows := groups[gk]
		if len(rows) == 0 {
			continue
		}
		vals := make([]interface{}, len(specs))
		for i, spec := range specs {
			var v interface{}
			if spec.index >= 0 && spec.index < len(rows[0]) {
				v = rows[0][spec.index]
			} else if spec.expr != nil {
				ev, err := evaluateExpression(c, rows[0], table.Columns, spec.expr, args)
				if err != nil {
					return groupOrder
				}
				v = ev
			}
			vals[i] = c.groupValue(spec, table.Columns, v)
		}
		keys[gk] = vals
	}
	out := append([]string(nil), groupOrder...)
	sort.SliceStable(out, func(a, b int) bool {
		ka, kb := keys[out[a]], keys[out[b]]
		for i := 0; i < len(ka) && i < len(kb); i++ {
			if cmp := compareValues(ka[i], kb[i]); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	return out
}

// groupsComeSorted reports whether MySQL's plan sorts stmt's groups: a
// sort-based aggregate, or GROUP BY columns leading an index of the table
// with a WHERE (if any) on that index's columns only.
func (c *Catalog) groupsComeSorted(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) bool {
	var aggs []*query.FunctionCall
	for _, col := range stmt.Columns {
		collectAggregatesFromExpr(col, &aggs)
	}
	if stmt.Having != nil {
		collectAggregatesFromExpr(stmt.Having, &aggs)
	}
	for _, fc := range aggs {
		if fc.Distinct {
			return true
		}
		switch strings.ToUpper(fc.Name) {
		case "GROUP_CONCAT", "JSON_ARRAYAGG", "JSON_OBJECTAGG":
			return true
		}
	}
	cols := make([]string, len(specs))
	for i, spec := range specs {
		if spec.index < 0 || spec.index >= len(table.Columns) {
			return false
		}
		cols[i] = table.Columns[spec.index].Name
	}
	for _, idx := range c.indexes {
		if !strings.EqualFold(idx.TableName, table.Name) || len(idx.Columns) < len(cols) {
			continue
		}
		leads := true
		for i, name := range cols {
			if !strings.EqualFold(idx.Columns[i], name) {
				leads = false
				break
			}
		}
		if !leads {
			continue
		}
		if stmt.Where == nil {
			return true
		}
		inIndex := true
		for _, name := range unqualifiedColumnNames(stmt.Where) {
			found := false
			for _, ic := range idx.Columns {
				if strings.EqualFold(ic, name) {
					found = true
					break
				}
			}
			if !found {
				inIndex = false
				break
			}
		}
		if inIndex {
			return true
		}
	}
	return false
}
