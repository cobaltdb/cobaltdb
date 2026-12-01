package catalog

import (
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed ranking windows. A single-table SELECT with window functions
// kept every row twice (its result row and the columns its windows read)
// and sorted them in memory: SELECT id, ROW_NUMBER() OVER (ORDER BY c)
// over 1M rows peaked at 886 MB. When the statement's rows go to a bound
// sink (catalog_row_stream.go), have no ORDER BY, DISTINCT or RLS, and
// every window function is ROW_NUMBER, RANK or DENSE_RANK over one
// window whose PARTITION BY and ORDER BY items are plain columns,
// windowStream extends each result row with its window keys (partition
// values, the partition's key, ORDER BY values; folded as
// evaluateWindowFunctions folds them) and the external sort of streamed
// ORDER BY (sortedScan, catalog_order_spill.go) orders the rows by them,
// ties in scan order; the ranks are counted as the sorted rows are
// passed on, and the keys dropped. Rows come in the window's order, as
// evaluateWindowFunctions leaves them without ORDER BY. Partitions whose
// keys compare equal but differ (a date and its midnight date-time in a
// text column) come in key order rather than first-appearance order.

var windowStreamOff atomic.Bool

// SetWindowStreaming turns streamed ranking windows on (the default) or
// off, for tests comparing them with the in-memory evaluation; it returns
// a function restoring the previous setting.
func SetWindowStreaming(on bool) func() {
	prev := !windowStreamOff.Swap(!on)
	return func() { windowStreamOff.Store(!prev) }
}

// windowStream computes a statement's ranking window functions over its
// rows sorted by their window keys.
type windowStream struct {
	we     *query.WindowExpr // the window every function uses
	cols   []int             // select positions of the window functions
	funcs  []string          // ROW_NUMBER, RANK or DENSE_RANK
	width  int               // select columns; the keys follow them
	pFolds []foldKind
	oFolds []foldKind

	// While the sorted rows are passed on.
	started        bool
	part           string
	prev           []interface{}
	n, rank, dense int64
}

// windowStreamFor returns the streamed evaluation of stmt's windows, or
// nil when they are evaluated in memory.
func (c *Catalog) windowStreamFor(stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef) *windowStream {
	if windowStreamOff.Load() || table == nil || stmt.Distinct || len(stmt.OrderBy) > 0 || len(stmt.GroupBy) > 0 || stmt.Having != nil {
		return nil
	}
	ws := &windowStream{width: len(selectCols)}
	windowNames := map[string]bool{}
	for i, ci := range selectCols {
		if len(ci.embeddedWindows) > 0 || ci.isAggregate || ci.hasEmbeddedAgg {
			return nil
		}
		if !ci.isWindow {
			continue
		}
		we := ci.windowExpr
		if we == nil || we.Filter != nil {
			return nil
		}
		switch we.Function {
		case "ROW_NUMBER", "RANK", "DENSE_RANK":
		default:
			return nil
		}
		if ws.we == nil {
			ws.we = we
		} else if !sameWindowKeys(ws.we, we) {
			return nil
		}
		ws.cols = append(ws.cols, i)
		ws.funcs = append(ws.funcs, we.Function)
		windowNames[strings.ToLower(ci.name)] = true
	}
	if ws.we == nil {
		return nil
	}
	for _, e := range ws.we.PartitionBy {
		if !plainWindowColumn(e, table, windowNames) {
			return nil
		}
	}
	for _, ob := range ws.we.OrderBy {
		if ob == nil || !plainWindowColumn(ob.Expr, table, windowNames) {
			return nil
		}
	}
	for _, k := range windowOrderJSONKinds(ws.we, selectCols, table) {
		if k != 0 {
			return nil // JSON order and peer keys
		}
	}
	ws.pFolds = c.windowExprsFold(ws.we.PartitionBy, selectCols, table)
	ws.oFolds = c.windowOrderFolds(ws.we, selectCols, table)
	return ws
}

// sameWindowKeys reports two windows partitioning and ordering rows
// alike (frames do not change ranks).
func sameWindowKeys(a, b *query.WindowExpr) bool {
	if len(a.PartitionBy) != len(b.PartitionBy) || len(a.OrderBy) != len(b.OrderBy) {
		return false
	}
	for i := range a.PartitionBy {
		if exprToSQL(a.PartitionBy[i]) != exprToSQL(b.PartitionBy[i]) {
			return false
		}
	}
	for i, x := range a.OrderBy {
		y := b.OrderBy[i]
		if x == nil || y == nil || exprToSQL(x.Expr) != exprToSQL(y.Expr) || x.Desc != y.Desc ||
			x.NullsSpecified != y.NullsSpecified || x.NullsFirst != y.NullsFirst {
			return false
		}
	}
	return true
}

// plainWindowColumn reports a reference to a column of table that names
// no window function's result.
func plainWindowColumn(e query.Expression, table *TableDef, windowNames map[string]bool) bool {
	var name string
	switch x := e.(type) {
	case *query.Identifier:
		name = x.Name
	case *query.QualifiedIdentifier:
		name = x.Column
	default:
		return false
	}
	return table.GetColumnIndex(name) >= 0 && !windowNames[strings.ToLower(name)]
}

// extend returns the result row followed by its window keys, as
// evaluateWindowFunctions computes them.
func (ws *windowStream) extend(c *Catalog, row, fullRow []interface{}, selectCols []selectColInfo, table *TableDef, args []interface{}) []interface{} {
	np, no := len(ws.we.PartitionBy), len(ws.we.OrderBy)
	out := make([]interface{}, ws.width, ws.width+np+1+no)
	copy(out, row)
	if np > 0 {
		vals := make([]interface{}, np)
		for i, e := range ws.we.PartitionBy {
			vals[i] = foldAt(ws.pFolds, i, c.evalWindowExprOnRow(e, row, selectCols, table, args, fullRow))
		}
		out = append(out, vals...)
		out = append(out, rowKeyForDedup(vals))
	}
	for i, ob := range ws.we.OrderBy {
		out = append(out, foldAt(ws.oFolds, i, c.evalWindowExprOnRow(ob.Expr, row, selectCols, table, args, fullRow)))
	}
	return out
}

// order is the sort of extended rows: partition values, the partition's
// key (keeping partitions whose values compare equal apart), the
// window's ORDER BY.
func (ws *windowStream) order() *rowOrder {
	np, no := len(ws.we.PartitionBy), len(ws.we.OrderBy)
	n := no
	if np > 0 {
		n += np + 1
	}
	o := &rowOrder{
		orderBy:   make([]*query.OrderByExpr, 0, n),
		colIdxs:   make([]int, n),
		folds:     make([]foldKind, n),
		enums:     make([][]string, n),
		jsonKinds: make([]int, n),
	}
	if np > 0 {
		for i := 0; i <= np; i++ {
			o.orderBy = append(o.orderBy, &query.OrderByExpr{})
		}
	}
	o.orderBy = append(o.orderBy, ws.we.OrderBy...)
	for i := range o.colIdxs {
		o.colIdxs[i] = ws.width + i
	}
	return o
}

// reset starts a pass over the sorted rows.
func (ws *windowStream) reset() {
	ws.started, ws.part, ws.prev = false, "", nil
}

// fill sets the window functions' values of the next sorted row.
func (ws *windowStream) fill(row []interface{}) {
	np, no := len(ws.we.PartitionBy), len(ws.we.OrderBy)
	at := ws.width
	part := ""
	if np > 0 {
		part, _ = row[at+np].(string)
		at += np + 1
	}
	ord := row[at : at+no]
	if !ws.started || part != ws.part {
		ws.started, ws.part = true, part
		ws.n, ws.rank, ws.dense = 0, 1, 1
	} else {
		for j := range ord {
			if compareValues(ws.prev[j], ord[j]) != 0 {
				ws.rank = ws.n + 1
				ws.dense++
				break
			}
		}
	}
	ws.n++
	ws.prev = ord
	for k, col := range ws.cols {
		switch ws.funcs[k] {
		case "ROW_NUMBER":
			row[col] = ws.n
		case "RANK":
			row[col] = ws.rank
		case "DENSE_RANK":
			row[col] = ws.dense
		}
	}
}
