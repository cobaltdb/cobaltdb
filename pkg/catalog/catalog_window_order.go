package catalog

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// The ORDER BY of an outer query with window functions over a derived
// table, a view evaluated as one or a materialized CTE
// (executeCTEWindowQuery, #60). It evaluated each item over the projected
// rows with the source's column definitions, so `ORDER BY d.v` read the
// result column at v's source position (often a window value, equal on
// every row) and LIMIT kept the wrong rows. Items resolve as MySQL 8.4 and
// 8.0 resolve them (https://dev.mysql.com/doc/refman/8.4/en/select.html:
// "MySQL resolves an unqualified column or alias reference in an ORDER BY
// clause by searching in the select_expr values, then in the columns of
// the tables in the FROM clause"):
//   - a position is the select item;
//   - a bare name is the select item of that name (an alias first), else
//     the source's column;
//   - anything else (a qualified name, an expression) is evaluated over
//     the source row followed by the result row, so a name is the source's
//     column before a result column (resolvePositionalRefs has already put
//     the aliased expressions in place of aliases inside expressions, but
//     only of aliases no source column has, as MySQL resolves them:
//     orderByExprAliases, #63);
//   - an item with a window function is computed with the select items'
//     windows as a hidden column (orderByWindowCols).

// orderByWindowCols appends to selectCols a hidden column for each ORDER
// BY item holding a window function, computed by evaluateWindowFunctions
// with the select items' windows, and returns, per item, its column (-1
// for an item without a window).
func orderByWindowCols(stmt *query.SelectStmt, selectCols []selectColInfo) ([]selectColInfo, []int) {
	cols := make([]int, len(stmt.OrderBy))
	for k, ob := range stmt.OrderBy {
		cols[k] = -1
		if ob == nil || !query.ExprContainsWindow(ob.Expr) {
			continue
		}
		name := "__orderby_" + strconv.Itoa(k)
		if we, ok := ob.Expr.(*query.WindowExpr); ok {
			selectCols = append(selectCols, selectColInfo{name: name, isWindow: true, windowExpr: we, orderByKey: k + 1})
		} else {
			var ews []*query.WindowExpr
			query.CollectWindowExprs(ob.Expr, &ews)
			selectCols = append(selectCols, selectColInfo{name: name, index: -1, originalExpr: ob.Expr, embeddedWindows: ews, orderByKey: k + 1})
		}
		cols[k] = len(selectCols) - 1
	}
	return selectCols, cols
}

// sortWindowResult sorts rows (the projected rows, windows computed: the
// first visible columns are the select list's, named returnColumns, then
// the hidden window columns of windowCols) by stmt's ORDER BY.
// sourceRows[r] is rows[r]'s source row, over sourceCols. Each row's keys
// are evaluated once and sorted by applyOrderBy, stably.
func (cat *Catalog) sortWindowResult(stmt *query.SelectStmt, args []interface{}, rows, sourceRows [][]interface{}, sourceCols []ColumnDef, returnColumns []string, windowCols []int) ([][]interface{}, error) {
	n, visible := len(stmt.OrderBy), len(returnColumns)
	if n == 0 || len(rows) < 2 || len(sourceRows) != len(rows) {
		return rows, nil
	}
	// resultCol is, per item, the result column it reads, or -1 to
	// evaluate it.
	resultCol := make([]int, n)
	for k, ob := range stmt.OrderBy {
		resultCol[k] = windowCols[k]
		if resultCol[k] >= 0 {
			continue
		}
		switch e := ob.Expr.(type) {
		case *query.NumberLiteral:
			// A position (query.OrdinalPosition: past 2147483647 its low 32
			// bits); a decimal, exponent or out-of-range number is a
			// constant, evaluated below.
			if pos, ok := query.OrdinalPosition(e); ok && pos >= 1 && pos <= visible {
				resultCol[k] = pos - 1
			}
		case *query.Identifier:
			if !strings.Contains(e.Name, ".") {
				for i, name := range returnColumns {
					if strings.EqualFold(name, e.Name) {
						resultCol[k] = i
						break
					}
				}
			}
		}
	}

	// Expressions read the source row, then the result row.
	exprCols := make([]ColumnDef, 0, len(sourceCols)+visible)
	exprCols = append(exprCols, sourceCols...)
	for _, name := range returnColumns {
		exprCols = append(exprCols, ColumnDef{Name: name})
	}

	// Sort rows hold the keys, then the row's index.
	sortCols := make([]selectColInfo, n)
	orderBy := make([]*query.OrderByExpr, n)
	ctx := &EvalContext{Catalog: cat, Columns: exprCols}
	folding := cat.foldingCollations.Load()
	for k, ob := range stmt.OrderBy {
		name := "__orderby_" + strconv.Itoa(k)
		sortCols[k] = selectColInfo{name: name, index: k, orderByKey: k + 1}
		item := *ob
		item.Expr = &query.Identifier{Name: name}
		orderBy[k] = &item
		expr := ob.Expr
		if c := resultCol[k]; c >= 0 && c < visible && c < len(stmt.Columns) {
			expr = stmt.Columns[c]
			if ae, ok := expr.(*query.AliasExpr); ok {
				expr = ae.Expr
			}
		}
		sortCols[k].jsonKind = query.JSONOperandKind(expr)
		if folding && windowCols[k] < 0 && !query.ExprContainsWindow(expr) {
			_, sortCols[k].folds = ctx.operandCollation(expr)
		}
	}
	keyed := make([][]interface{}, len(rows))
	evalRow := make([]interface{}, 0, len(sourceCols)+visible)
	for r, row := range rows {
		keys := make([]interface{}, n+1)
		for k, ob := range stmt.OrderBy {
			if c := resultCol[k]; c >= 0 {
				if c < len(row) {
					keys[k] = row[c]
				}
				continue
			}
			// Each part at its full width, so the result columns stay in
			// place after a short source row.
			evalRow = evalRow[:0]
			for i := range sourceCols {
				var v interface{}
				if i < len(sourceRows[r]) {
					v = sourceRows[r][i]
				}
				evalRow = append(evalRow, v)
			}
			for i := 0; i < visible; i++ {
				var v interface{}
				if i < len(row) {
					v = row[i]
				}
				evalRow = append(evalRow, v)
			}
			v, err := evaluateExpression(cat, evalRow, exprCols, ob.Expr, args)
			if err != nil {
				return nil, fmt.Errorf("ORDER BY: %w", err)
			}
			keys[k] = v
		}
		keys[n] = r
		keyed[r] = keys
	}
	keyed = cat.applyOrderBy(keyed, sortCols, orderBy)
	sorted := make([][]interface{}, len(rows))
	for i, keys := range keyed {
		sorted[i] = rows[keys[n].(int)]
	}
	return sorted, nil
}
