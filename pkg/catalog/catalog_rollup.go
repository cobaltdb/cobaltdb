package catalog

import (
	"fmt"
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// GROUP BY a, b WITH ROLLUP adds super-aggregate rows: one per (a) group
// and a grand total, with NULL in the rolled-up columns. Each level runs
// as the same SELECT grouped by a prefix of the GROUP BY list, where the
// rolled-up group expressions (outside aggregates) read as NULL and
// GROUPING(expr) as 1. The rows are then ordered as MySQL emits them: by
// the group values (NULLs first), each subtotal after its group's rows,
// the grand total last. ORDER BY, LIMIT and OFFSET apply to that result.

const rollupKeyPrefix = "__rollup_key_"

func (c *Catalog) selectRollup(stmt *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	groups := rollupGroupExprs(stmt)
	n := len(groups)
	type keyedRow struct {
		row  []interface{}
		keys []interface{} // nil entry past the level = rolled up
		lvl  int
	}
	var all []keyedRow
	var names []string
	for k := n; k >= 0; k-- {
		level := c.rollupLevel(stmt, groups, k)
		cols, rows, err := c.selectLockedInternal(level, args, false)
		if err != nil {
			return nil, nil, err
		}
		visible := len(cols) - k
		if k == n {
			names = cols[:visible]
			if len(rows) == 0 {
				return names, nil, nil
			}
		}
		for _, r := range rows {
			if len(r) < visible+k {
				return nil, nil, fmt.Errorf("WITH ROLLUP: unexpected result width")
			}
			all = append(all, keyedRow{row: r[:visible], keys: r[visible : visible+k], lvl: k})
		}
	}
	order := c.rollupKeyOrder(stmt, groups)
	for i := range all {
		for p, v := range all[i].keys {
			all[i].keys[p] = order[p](v)
		}
	}
	sort.SliceStable(all, func(i, j int) bool {
		a, b := all[i], all[j]
		for p := 0; p < n; p++ {
			aRolled, bRolled := p >= a.lvl, p >= b.lvl
			switch {
			case aRolled && bRolled:
				return false
			case aRolled:
				return false
			case bRolled:
				return true
			}
			if cmp := compareValues(a.keys[p], b.keys[p]); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	rows := make([][]interface{}, len(all))
	for i, r := range all {
		rows[i] = r.row
	}
	if len(stmt.OrderBy) == 0 && stmt.Limit == nil && stmt.Offset == nil {
		return names, rows, nil
	}

	// ORDER BY / LIMIT over the result: a sort key that repeats a select
	// expression refers to its column.
	name := "__rollup_result"
	cleanup := c.setLocalCTEResult(name, &cteResultSet{columns: names, rows: rows})
	defer cleanup()
	outer := &query.SelectStmt{
		Columns: []query.Expression{&query.StarExpr{}},
		From:    &query.TableRef{Name: name, Alias: name},
		Limit:   stmt.Limit,
		Offset:  stmt.Offset,
	}
	for _, ob := range stmt.OrderBy {
		expr := ob.Expr
		text := strings.ToLower(exprToSQL(expr))
		for i, col := range stmt.Columns {
			inner := col
			if ae, ok := col.(*query.AliasExpr); ok {
				inner = ae.Expr
			}
			if i < len(names) && strings.ToLower(exprToSQL(inner)) == text {
				expr = &query.Identifier{Name: names[i]}
				break
			}
		}
		copied := *ob
		copied.Expr = expr
		outer.OrderBy = append(outer.OrderBy, &copied)
	}
	return c.selectLockedInternal(outer, args, false)
}

// rollupKeyOrder gives each group expression the sort key MySQL orders
// rollup rows by: an ENUM column's position in its declaration, a value
// under a case-insensitive collation folded, else the value.
func (c *Catalog) rollupKeyOrder(stmt *query.SelectStmt, groups []query.Expression) []func(interface{}) interface{} {
	type src struct {
		alias string
		def   *TableDef
	}
	var tables []src
	add := func(ref *query.TableRef) {
		if ref == nil || ref.Name == "" || ref.Subquery != nil {
			return
		}
		if t, err := c.getTableLocked(ref.Name); err == nil {
			alias := ref.Alias
			if alias == "" {
				alias = ref.Name
			}
			tables = append(tables, src{alias, t})
		}
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		add(j.Table)
	}
	column := func(e query.Expression) *ColumnDef {
		var qual, name string
		switch x := e.(type) {
		case *query.Identifier:
			name = x.Name
		case *query.QualifiedIdentifier:
			qual, name = x.Table, x.Column
		default:
			return nil
		}
		var found *ColumnDef
		for _, t := range tables {
			if qual != "" && !strings.EqualFold(qual, t.alias) {
				continue
			}
			for i := range t.def.Columns {
				if strings.EqualFold(t.def.Columns[i].Name, name) {
					if found != nil {
						return nil // ambiguous
					}
					found = &t.def.Columns[i]
				}
			}
		}
		return found
	}
	identity := func(v interface{}) interface{} { return v }
	out := make([]func(interface{}) interface{}, len(groups))
	for i, g := range groups {
		out[i] = identity
		if col := column(g); col != nil {
			if values := orderValues(col.SQLType); values != nil {
				out[i] = func(v interface{}) interface{} {
					if v == nil {
						return nil
					}
					return enumOrdinal(values, v)
				}
			} else if k := columnFoldKind(col); k.on() {
				out[i] = k.fold
			}
			continue
		}
		if len(tables) == 1 {
			if k := c.exprFolds(g, tables[0].def.Columns); k.on() {
				out[i] = k.fold
			}
		}
	}
	return out
}

// rollupGroupExprs resolves GROUP BY items that name a select item (by
// position or alias) to its expression.
func rollupGroupExprs(stmt *query.SelectStmt) []query.Expression {
	out := make([]query.Expression, len(stmt.GroupBy))
	for i, g := range stmt.GroupBy {
		out[i] = g
		switch e := g.(type) {
		case *query.NumberLiteral:
			// Only a position names a select item; 1.0 or 1e0 is a
			// constant key (query.OrdinalPosition).
			if p, ok := query.OrdinalPosition(e); ok && p >= 1 && p <= len(stmt.Columns) {
				out[i] = unaliased(stmt.Columns[p-1])
			}
		case *query.Identifier:
			for _, col := range stmt.Columns {
				if ae, ok := col.(*query.AliasExpr); ok && strings.EqualFold(ae.Alias, e.Name) {
					out[i] = ae.Expr
				}
			}
		}
	}
	return out
}

func unaliased(e query.Expression) query.Expression {
	if ae, ok := e.(*query.AliasExpr); ok {
		return ae.Expr
	}
	return e
}

// rollupLevel is stmt grouped by the first k group expressions, the others
// rolled up, with the k group values appended as key columns.
func (c *Catalog) rollupLevel(stmt *query.SelectStmt, groups []query.Expression, k int) *query.SelectStmt {
	level, _ := query.CloneStatement(stmt).(*query.SelectStmt)
	level.Rollup = false
	level.OrderBy, level.Limit, level.Offset = nil, nil, nil
	level.GroupBy = level.GroupBy[:k]
	if k == 0 {
		// The grand total is one group even when the select list has no
		// aggregate (SELECT g FROM t GROUP BY g WITH ROLLUP, ANY_VALUE):
		// without a GROUP BY that query returned every row. A constant
		// key keeps one group, and none over no rows, as in MySQL.
		level.GroupBy = []query.Expression{&query.StringLiteral{Value: ""}}
	}
	rolled := map[string]bool{}
	for _, g := range groups[k:] {
		rolled[strings.ToLower(exprToSQL(g))] = true
	}
	all := map[string]bool{}
	for _, g := range groups {
		all[strings.ToLower(exprToSQL(g))] = true
	}
	sub := func(e query.Expression) query.Expression { return rollupSubstitute(e, rolled, all) }
	for i, col := range level.Columns {
		if ae, ok := col.(*query.AliasExpr); ok {
			level.Columns[i] = &query.AliasExpr{Expr: sub(ae.Expr), Alias: ae.Alias}
			continue
		}
		replaced := sub(col)
		if replaced != col {
			// Keep the item's result column name.
			name := ""
			switch e := col.(type) {
			case *query.Identifier:
				name = e.Name
			case *query.QualifiedIdentifier:
				name = e.Column
			default:
				if i < len(stmt.ColumnText) && stmt.ColumnText[i] != "" {
					name = stmt.ColumnText[i]
				} else {
					name = exprToSQL(col)
				}
			}
			level.Columns[i] = &query.AliasExpr{Expr: replaced, Alias: name}
		}
	}
	level.ColumnText = nil
	if len(stmt.ColumnText) == len(stmt.Columns) {
		level.ColumnText = append([]string(nil), stmt.ColumnText...)
	}
	if level.Having != nil {
		level.Having = sub(level.Having)
	}
	for i := 0; i < k; i++ {
		level.Columns = append(level.Columns, &query.AliasExpr{Expr: groups[i], Alias: fmt.Sprintf("%s%d", rollupKeyPrefix, i)})
		if level.ColumnText != nil {
			level.ColumnText = append(level.ColumnText, "")
		}
	}
	return level
}

// rollupSubstitute replaces rolled-up group expressions outside aggregate
// calls with NULL, and GROUPING(e) with 1 or 0.
func rollupSubstitute(e query.Expression, rolled, groups map[string]bool) query.Expression {
	if e == nil {
		return nil
	}
	if fc, ok := e.(*query.FunctionCall); ok {
		if strings.EqualFold(fc.Name, "GROUPING") && len(fc.Args) == 1 {
			v := 0.0
			if rolled[strings.ToLower(exprToSQL(fc.Args[0]))] {
				v = 1
			}
			return &query.NumberLiteral{Value: v, Raw: fmt.Sprint(v)}
		}
		if isAggregateCall(fc) {
			return e
		}
	}
	if groups[strings.ToLower(exprToSQL(e))] {
		if rolled[strings.ToLower(exprToSQL(e))] {
			return &query.NullLiteral{}
		}
		return e
	}
	switch x := e.(type) {
	case *query.BinaryExpr:
		return &query.BinaryExpr{Left: rollupSubstitute(x.Left, rolled, groups), Operator: x.Operator, Right: rollupSubstitute(x.Right, rolled, groups)}
	case *query.UnaryExpr:
		return &query.UnaryExpr{Operator: x.Operator, Expr: rollupSubstitute(x.Expr, rolled, groups)}
	case *query.FunctionCall:
		cp := *x
		cp.Args = make([]query.Expression, len(x.Args))
		for i, a := range x.Args {
			cp.Args[i] = rollupSubstitute(a, rolled, groups)
		}
		return &cp
	case *query.CaseExpr:
		cp := &query.CaseExpr{Expr: rollupSubstitute(x.Expr, rolled, groups), Else: rollupSubstitute(x.Else, rolled, groups)}
		for _, w := range x.Whens {
			cp.Whens = append(cp.Whens, &query.WhenClause{Condition: rollupSubstitute(w.Condition, rolled, groups), Result: rollupSubstitute(w.Result, rolled, groups)})
		}
		return cp
	case *query.IsNullExpr:
		cp := *x
		cp.Expr = rollupSubstitute(x.Expr, rolled, groups)
		return &cp
	case *query.CastExpr:
		cp := *x
		cp.Expr = rollupSubstitute(x.Expr, rolled, groups)
		return &cp
	}
	return e
}
