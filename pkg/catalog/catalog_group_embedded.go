package catalog

import (
	"reflect"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Aggregates inside select items. An item such as SUM(a) / COUNT(*),
// ROUND(AVG(x), 2) or LENGTH(GROUP_CONCAT(c)) (selectColInfo.hasEmbeddedAgg)
// was evaluated over its group's rows (evaluateExprWithGroupAggregates),
// so a GROUP BY with one held every row of the table: 1M rows of
// LENGTH(GROUP_CONCAT(c)) ... GROUP BY k peaked at 1.27 GB. A streamed
// GROUP BY (catalog_group_stream.go, catalog_join_group_stream.go) gives
// each call in such an item an accumulator of its own: the folder's
// columns are the select columns followed by one aggregate column per
// call (withEmbeddedAggregates), and the item's value is its expression
// with the calls replaced by their results (replaceAggregatesInExpr),
// evaluated over the group's first row, as the full pass evaluates it.

// embeddedAggregate is an aggregate call inside a select item and its
// column among the folder's columns.
type embeddedAggregate struct {
	call *query.FunctionCall
	col  int
}

// withEmbeddedAggregates returns selectCols followed by a column for each
// aggregate call inside the items with embedded aggregates, and for each
// such item (by select column) its calls. ok is false when an item cannot
// stream: it holds window functions, or a call holds another aggregate.
func withEmbeddedAggregates(stmt *query.SelectStmt, selectCols []selectColInfo) (cols []selectColInfo, embedded map[int][]embeddedAggregate, ok bool) {
	cols = selectCols
	for i, ci := range selectCols {
		if !ci.hasEmbeddedAgg {
			continue
		}
		if len(ci.embeddedWindows) > 0 || ci.originalExpr == nil {
			return nil, nil, false
		}
		var calls []*query.FunctionCall
		collectAggregatesFromExpr(ci.originalExpr, &calls)
		if len(calls) == 0 {
			// Hidden ORDER BY expressions of grouped queries are flagged
			// whether or not they aggregate (addHiddenGroupOrderByExprs):
			// one with nothing to accumulate reads the first row.
			if plainGroupItem(ci.originalExpr) {
				continue
			}
			return nil, nil, false
		}
		if embedded == nil {
			// The select columns are not appended to in place.
			cols = append(make([]selectColInfo, 0, len(selectCols)+len(calls)), selectCols...)
			embedded = make(map[int][]embeddedAggregate)
		}
		for _, call := range calls {
			var nested []*query.FunctionCall
			for _, arg := range call.Args {
				collectAggregatesFromExpr(arg, &nested)
			}
			if len(nested) > 0 {
				return nil, nil, false
			}
			col := aggregateCallColumn(call, stmt, refAlias(stmt.From))
			col.aggregateType = toUpperFast(col.aggregateType)
			col.roundArg = ci.roundArg // grouped through a temporary table
			embedded[i] = append(embedded[i], embeddedAggregate{call: call, col: len(cols)})
			cols = append(cols, col)
		}
	}
	return cols, embedded, true
}

// plainGroupItem reports an expression with no aggregate call, window,
// subquery or variable assignment anywhere in it (collectAggregatesFromExpr
// does not walk every node): its value over a group is its value over the
// group's first row.
func plainGroupItem(e query.Expression) bool {
	plain := true
	var visit func(v reflect.Value, depth int)
	visit = func(v reflect.Value, depth int) {
		if !plain || !v.IsValid() {
			return
		}
		if depth > 64 {
			plain = false
			return
		}
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.FunctionCall:
				if isAggregateCall(x) {
					plain = false
					return
				}
			case *query.WindowExpr, *query.SubqueryExpr, *query.ExistsExpr, *query.SelectStmt, *query.UserVarAssign, query.PredicateFunc:
				plain = false
				return
			}
			visit(v.Elem(), depth+1)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					visit(v.Field(i), depth+1)
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				visit(v.Index(i), depth+1)
			}
		case reflect.Func:
			plain = false
		}
	}
	visit(reflect.ValueOf(e), 0)
	return plain
}

// embeddedAggregateValue is the value of the select item i, which has
// embedded aggregates, for the group st (first: its first row over
// columns).
func (c *Catalog) embeddedAggregateValue(g *groupFolder, st *groupState, i int, ci selectColInfo, first []interface{}, columns []ColumnDef, args []interface{}) (interface{}, error) {
	if first == nil && emptyGroupNullItem(ci.originalExpr) {
		return nil, nil
	}
	values := make(map[*query.FunctionCall]interface{}, len(g.embedded[i]))
	for _, e := range g.embedded[i] {
		v := st.aggregateResult(g.aggIdx[e.col], g.selectCols[e.col])
		if err := aggregateFailureErr(v); err != nil {
			return nil, err
		}
		values[e.call] = v
	}
	return evaluateExpression(c, first, columns, replaceAggregatesInExpr(ci.originalExpr, values), args)
}
