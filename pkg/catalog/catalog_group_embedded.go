package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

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
			embedded[i] = append(embedded[i], embeddedAggregate{call: call, col: len(cols)})
			cols = append(cols, col)
		}
	}
	return cols, embedded, true
}

// embeddedAggregateValue is the value of the select item i, which has
// embedded aggregates, for the group st (first: its first row over
// columns).
func (c *Catalog) embeddedAggregateValue(g *groupFolder, st *groupState, i int, ci selectColInfo, first []interface{}, columns []ColumnDef, args []interface{}) (interface{}, error) {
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
