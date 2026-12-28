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
	if !c.groupsSortedByKey(table, stmt, specs, len(groupOrder)) {
		return groupOrder
	}
	return c.groupOrderByKey(table.Columns, args, specs, groups, groupOrder)
}

// groupsSortedByKey reports whether sortedGroupOrder sorts n groups.
func (c *Catalog) groupsSortedByKey(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec, n int) bool {
	return n >= 2 && (len(stmt.OrderBy) == 0 || c.groupSortTiesFollowed(stmt)) && !stmt.Rollup && c.groupsComeSorted(table, stmt, specs)
}

// sortedJoinGroupOrder is sortedGroupOrder for grouped joins, which MySQL
// sorts for a sort-based aggregate only (an index read cannot group rows
// of a join).
func (c *Catalog) sortedJoinGroupOrder(columns []ColumnDef, stmt *query.SelectStmt, args []interface{}, specs []groupBySpec, groups map[string][][]interface{}, groupOrder []string) []string {
	if len(groupOrder) < 2 || len(stmt.OrderBy) > 0 || stmt.Rollup || !sortBasedAggregates(stmt) {
		return groupOrder
	}
	return c.groupOrderByKey(columns, args, specs, groups, groupOrder)
}

// groupOrderByKey sorts groupOrder by each group's key values (read from
// its first row), NULL first.
func (c *Catalog) groupOrderByKey(columns []ColumnDef, args []interface{}, specs []groupBySpec, groups map[string][][]interface{}, groupOrder []string) []string {
	keys := make(map[string][]interface{}, len(groupOrder))
	for _, gk := range groupOrder {
		rows := groups[gk]
		if len(rows) == 0 {
			continue
		}
		vals, err := c.groupKeyValues(columns, args, specs, rows[0])
		if err != nil {
			return groupOrder
		}
		keys[gk] = vals
	}
	out := append([]string(nil), groupOrder...)
	sort.SliceStable(out, func(a, b int) bool {
		ka, kb := keys[out[a]], keys[out[b]]
		for i := 0; i < len(ka) && i < len(kb); i++ {
			if cmp := compareValues(ka[i], kb[i]); cmp != 0 {
				return (cmp < 0) != (i < len(specs) && specs[i].desc)
			}
		}
		return false
	})
	return out
}

// groupKeyValues is a group's GROUP BY values as groups are sorted by
// them, read from its first row.
func (c *Catalog) groupKeyValues(columns []ColumnDef, args []interface{}, specs []groupBySpec, first []interface{}) ([]interface{}, error) {
	vals := make([]interface{}, len(specs))
	for i, spec := range specs {
		var v interface{}
		if spec.index >= 0 && spec.index < len(first) {
			v = first[spec.index]
		} else if spec.expr != nil {
			ev, err := evaluateExpression(c, first, columns, spec.expr, args)
			if err != nil {
				return nil, err
			}
			v = ev
		}
		// An ENUM sorts by position, a SET by bit mask, as MySQL's
		// sort and index order them.
		if ov := groupColumnOrderValues(spec, columns); ov != nil && v != nil {
			vals[i] = enumOrdinal(ov, v)
			continue
		}
		vals[i] = c.groupValue(spec, columns, v)
	}
	return vals, nil
}

// groupsComeSorted reports whether MySQL's plan sorts stmt's groups: a
// sort-based aggregate, or GROUP BY columns leading an index of the table
// with a WHERE (if any) on that index's columns only.
func (c *Catalog) groupsComeSorted(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) bool {
	if sortBasedAggregates(stmt) {
		return true
	}
	return c.groupIndexRead(table, stmt, specs, false) != nil
}

// groupsReadBackward reports whether MySQL reads stmt's rows by a
// backward index scan: the groups come from an index (groupIndexRead) and
// ORDER BY names the GROUP BY columns, in order, all DESC. Each group then
// meets its rows in descending key order, which decides the last digits
// of STD/VARIANCE and floating SUM/AVG, GROUP_CONCAT's order without ORDER
// BY and the value a case-insensitive group shows (`GROUP BY region ORDER
// BY region DESC`, as Superset sorts its charts).
func (c *Catalog) groupsReadBackward(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec) bool {
	if len(stmt.OrderBy) != len(specs) || len(specs) == 0 {
		return false
	}
	cols := c.groupIndexRead(table, stmt, specs, true)
	if cols == nil {
		return false
	}
	for i, o := range stmt.OrderBy {
		if !o.Desc || o.NullsSpecified {
			return false
		}
		expr := o.Expr
		if id, ok := expr.(*query.Identifier); ok && !isSelectItemNode(stmt, expr) {
			// A select alias of the column: ORDER BY r for region AS r.
			// A position is its item's own node (resolvePositionalRefs),
			// never an alias: SELECT k AS x, GROUP_CONCAT(s) AS k ...
			// ORDER BY 1 DESC reads k backward (#81).
			for _, item := range stmt.Columns {
				if a, ok := item.(*query.AliasExpr); ok && strings.EqualFold(a.Alias, id.Name) {
					expr = a.Expr
					break
				}
			}
		}
		var name string
		switch e := expr.(type) {
		case *query.Identifier:
			name = e.Name
		case *query.QualifiedIdentifier:
			if !qualifierNamesTable(e.Table, stmt, table) {
				return false
			}
			name = e.Column
		default:
			return false
		}
		if !strings.EqualFold(name, cols[i]) {
			return false
		}
	}
	return true
}

// groupIndexRead returns the GROUP BY columns of stmt when MySQL groups
// its rows by reading an index: they lead an index of the table and the
// WHERE (if any) names that index's columns only, or other columns, which
// the scan filters, unless one leads another key, whose range MySQL reads
// instead (EXPLAIN on 20,000 rows: index, Using where); nil otherwise.
// ordered (an ORDER BY the index scan also saves) no longer changes it.
//
// JSON_ARRAYAGG and JSON_OBJECTAGG make MySQL sort the rows instead.
func (c *Catalog) groupIndexRead(table *TableDef, stmt *query.SelectStmt, specs []groupBySpec, ordered bool) []string {
	if jsonAggregates(stmt) {
		return nil
	}
	cols := make([]string, len(specs))
	for i, spec := range specs {
		switch {
		case spec.index >= 0 && spec.index < len(table.Columns):
			cols[i] = table.Columns[spec.index].Name
		case spec.expr != nil:
			// GROUP BY t.col names the table's column.
			q, ok := spec.expr.(*query.QualifiedIdentifier)
			if !ok || table.GetColumnIndex(q.Column) < 0 || !qualifierNamesTable(q.Table, stmt, table) {
				return nil
			}
			cols[i] = q.Column
		default:
			return nil
		}
	}
	// WHERE qa.id >= 1 names the table's id: the checks below read bare
	// names.
	where := stmt.Where
	if where != nil {
		alias := ""
		if stmt.From != nil {
			alias = stmt.From.Alias
		}
		where = unqualifyIndexExpr(where, table.Name, []string{alias})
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
		if where == nil {
			return cols
		}
		inIndex := true
		for _, name := range unqualifiedColumnNames(where) {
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
		if inIndex || !c.whereLeadsOtherKey(table, where, idx.Name) {
			return cols
		}
	}
	return nil
}

// whereLeadsOtherKey reports whether where names the first column of the
// table's primary key or of an index other than skip.
func (c *Catalog) whereLeadsOtherKey(table *TableDef, where query.Expression, skip string) bool {
	names := unqualifiedColumnNames(where)
	leads := func(col string) bool {
		for _, n := range names {
			if strings.EqualFold(n, col) {
				return true
			}
		}
		return false
	}
	if len(table.PrimaryKey) > 0 && leads(table.PrimaryKey[0]) {
		return true
	}
	for _, idx := range c.indexes {
		if idx.Name != skip && strings.EqualFold(idx.TableName, table.Name) && len(idx.Columns) > 0 && leads(idx.Columns[0]) {
			return true
		}
	}
	return false
}

// sortBasedAggregates reports an aggregate MySQL computes by sorting the
// rows (GROUP_CONCAT, JSON_ARRAYAGG, JSON_OBJECTAGG, DISTINCT ones but
// MIN/MAX), so its groups come out in key order.
func sortBasedAggregates(stmt *query.SelectStmt) bool {
	var aggs []*query.FunctionCall
	for _, col := range stmt.Columns {
		collectAggregatesFromExpr(col, &aggs)
	}
	if stmt.Having != nil {
		collectAggregatesFromExpr(stmt.Having, &aggs)
	}
	for _, fc := range aggs {
		switch strings.ToUpper(fc.Name) {
		case "GROUP_CONCAT", "JSON_ARRAYAGG", "JSON_OBJECTAGG":
			return true
		case "MIN", "MAX":
			// MIN/MAX(DISTINCT x) is MIN/MAX(x): MySQL aggregates it in a
			// temporary table.
		default:
			if fc.Distinct {
				return true
			}
		}
	}
	return false
}

// SortBasedAggregates reports whether MySQL groups stmt by sorting its rows
// for an aggregate (sortBasedAggregates): its MIN/MAX of an ENUM or SET
// column then lose the ENUM/SET flag (the engine's result types read it).
func SortBasedAggregates(stmt *query.SelectStmt) bool {
	return stmt != nil && len(stmt.GroupBy) > 0 && sortBasedAggregates(stmt)
}

// jsonAggregates reports a JSON_ARRAYAGG or JSON_OBJECTAGG among the
// statement's select items and HAVING.
func jsonAggregates(stmt *query.SelectStmt) bool {
	var aggs []*query.FunctionCall
	for _, col := range stmt.Columns {
		collectAggregatesFromExpr(col, &aggs)
	}
	if stmt.Having != nil {
		collectAggregatesFromExpr(stmt.Having, &aggs)
	}
	for _, fc := range aggs {
		if n := strings.ToUpper(fc.Name); n == "JSON_ARRAYAGG" || n == "JSON_OBJECTAGG" {
			return true
		}
	}
	return false
}

// qualifierNamesTable reports whether qualifier names the statement's
// single table, by alias or name.
func qualifierNamesTable(qualifier string, stmt *query.SelectStmt, table *TableDef) bool {
	if stmt.From != nil && stmt.From.Alias != "" {
		return strings.EqualFold(qualifier, stmt.From.Alias)
	}
	return strings.EqualFold(qualifier, table.Name)
}

// groupColumnOrderValues is orderValues of the column a GROUP BY spec
// names (nil for expressions and other types).
func groupColumnOrderValues(spec groupBySpec, columns []ColumnDef) []string {
	idx := spec.index
	if idx < 0 {
		if q, ok := spec.expr.(*query.QualifiedIdentifier); ok {
			for i := range columns {
				if strings.EqualFold(columns[i].Name, q.Column) {
					idx = i
					break
				}
			}
		}
	}
	if idx < 0 || idx >= len(columns) {
		return nil
	}
	return orderValues(columns[idx].SQLType)
}

// isSelectItemNode reports whether expr is the node of one of stmt's select
// items (alias removed), as resolvePositionalRefs leaves an ORDER BY or
// GROUP BY position (#65, #81).
func isSelectItemNode(stmt *query.SelectStmt, expr query.Expression) bool {
	for _, col := range stmt.Columns {
		if a, ok := col.(*query.AliasExpr); ok {
			col = a.Expr
		}
		if col == expr {
			return true
		}
	}
	return false
}

// GroupsThroughTemporaryTable reports whether MySQL groups stmt in a
// temporary table rather than by an index read or a sort: a GROUP BY of
// joined tables, of an expression or of columns no index of the table
// starts with, or one ordered by more than its group columns, without a
// sort-based aggregate or WITH ROLLUP. MySQL's temporary table turns a
// MAX(YEAR(d)) into a LONGLONG, while an index read or a sort keeps it a
// YEAR (the engine's result types read this).
func (c *Catalog) GroupsThroughTemporaryTable(stmt *query.SelectStmt) bool {
	if stmt == nil || len(stmt.GroupBy) == 0 || stmt.Rollup || sortBasedAggregates(stmt) {
		return false
	}
	if stmt.From == nil || stmt.From.Name == "" || stmt.From.Subquery != nil || stmt.From.SubqueryStmt != nil || stmt.From.JoinGroup != nil || len(stmt.Joins) > 0 {
		return true
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(stmt.From.Name)
	if err != nil {
		return true
	}
	groupCol := func(e query.Expression) string {
		switch x := e.(type) {
		case *query.Identifier:
			if table.GetColumnIndex(x.Name) >= 0 {
				return x.Name
			}
		case *query.QualifiedIdentifier:
			if table.GetColumnIndex(x.Column) >= 0 && qualifierNamesTable(x.Table, stmt, table) {
				return x.Column
			}
		}
		return ""
	}
	cols := make([]string, len(stmt.GroupBy))
	for i, g := range stmt.GroupBy {
		if cols[i] = groupCol(g); cols[i] == "" {
			return true
		}
	}
	for _, o := range stmt.OrderBy {
		name := groupCol(o.Expr)
		found := false
		for _, col := range cols {
			if name != "" && strings.EqualFold(name, col) {
				found = true
				break
			}
		}
		if !found {
			return true
		}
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
		if leads {
			return false
		}
	}
	if len(table.PrimaryKey) >= len(cols) {
		leads := true
		for i, name := range cols {
			if !strings.EqualFold(table.PrimaryKey[i], name) {
				leads = false
				break
			}
		}
		if leads {
			return false
		}
	}
	return true
}
