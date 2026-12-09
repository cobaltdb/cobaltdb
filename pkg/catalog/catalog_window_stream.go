package catalog

import (
	"bufio"
	"errors"
	"io"
	"reflect"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed ranking windows. A single-table SELECT with window functions
// kept every row twice (its result row and the columns its windows read)
// and sorted them in memory: SELECT id, ROW_NUMBER() OVER (ORDER BY c)
// over 1M rows peaked at 886 MB. When the statement's rows go to a bound
// sink (catalog_row_stream.go), have no DISTINCT or RLS, and
// every window function is ROW_NUMBER, RANK or DENSE_RANK over one
// window whose PARTITION BY and ORDER BY items are plain columns,
// windowStream extends each result row with its window keys (partition
// values, the partition's key, ORDER BY values; folded as
// evaluateWindowFunctions folds them) and the external sort of streamed
// ORDER BY (sortedScan, catalog_order_spill.go) orders the rows by them,
// ties in scan order; the ranks are counted as the sorted rows are
// passed on, and the keys dropped. Rows come in the window's order, as
// evaluateWindowFunctions leaves them without ORDER BY; with an ORDER BY
// they go through a second sortedScan by it (hidden ORDER BY columns
// dropped there), ties in the window's order as applyOrderBy's stable
// sort leaves them. Partitions whose
// keys compare equal but differ (a date and its midnight date-time in a
// text column) come in key order rather than first-appearance order.
//
// COUNT, SUM, AVG, MIN and MAX over the window (no frame: up to the last
// peer with ORDER BY, else the partition) stream too: each row also
// carries its arguments' values after the keys, the rows of a peer group
// (the partition, without ORDER BY) are held until the group ends -
// past sortSpillBytes in a scratch-file spool - and get the values the
// accumulators hold then, as evalWindowAggFunc computes them. PARTITION
// BY, ORDER BY and argument expressions may be any deterministic
// expressions without subqueries or variables (storedExprViolation)
// that name no window result: evalWindowExprOnRow evaluates them on the
// table row, as the in-memory pass does.

var windowStreamOff atomic.Bool

// SetWindowStreaming turns streamed ranking windows on (the default) or
// off, for tests comparing them with the in-memory evaluation; it returns
// a function restoring the previous setting.
func SetWindowStreaming(on bool) func() {
	prev := !windowStreamOff.Swap(!on)
	return func() { windowStreamOff.Store(!prev) }
}

// windowStream computes a statement's ranking and aggregate window
// functions over its rows sorted by their window keys.
type windowStream struct {
	cat    *Catalog
	we     *query.WindowExpr // the window every function uses
	cols   []int             // select positions of the ranking functions
	funcs  []string          // ROW_NUMBER, RANK or DENSE_RANK
	aggs   []*windowStreamAgg
	width  int // select columns; the keys follow them, then the arguments
	pFolds []foldKind
	oFolds []foldKind

	// While the sorted rows are passed on.
	started        bool
	part           string
	prev           []interface{}
	n, rank, dense int64
	held           [][]interface{} // the peer group's rows (aggregates)
	heldBytes      int64
	spool          *rowSpool // the peer group's rows past sortSpillBytes
	spilling       bool      // the group's rows are in the spool
	noSpool        bool      // no scratch files
	one            [][]interface{}
}

// windowStreamAgg is one aggregate window function of a streamed window.
type windowStreamAgg struct {
	col   int    // select position
	fn    string // COUNT, SUM, AVG, MIN or MAX
	arg   query.Expression
	star  bool // COUNT(*)
	fold  foldKind
	proto sumAccumulator
	acc   sumAccumulator
	count int64
	ext   interface{} // MIN/MAX so far
}

func (a *windowStreamAgg) reset() {
	a.acc, a.count, a.ext = a.proto, 0, nil
}

// add folds one row's argument value in, as evalWindowAggFunc does.
func (a *windowStreamAgg) add(v interface{}) {
	switch a.fn {
	case "COUNT":
		if a.star || v != nil {
			a.count++
		}
	case "SUM":
		a.acc.add(v)
	case "AVG":
		if v != nil {
			if _, ok := toFloat64(arithmeticOperand(v)); ok {
				a.acc.add(v)
				a.count++
			}
		}
	case "MIN":
		if v != nil && (a.ext == nil || minMaxCompare(a.fold, v, a.ext) < 0) {
			a.ext = v
		}
	case "MAX":
		if v != nil && (a.ext == nil || minMaxCompare(a.fold, v, a.ext) > 0) {
			a.ext = v
		}
	}
}

// value is the function's value for the rows added so far.
func (a *windowStreamAgg) value() interface{} {
	switch a.fn {
	case "COUNT":
		return a.count
	case "SUM":
		return a.acc.result()
	case "AVG":
		return a.acc.average(a.count)
	}
	return a.ext
}

// windowStreamFor returns the streamed evaluation of stmt's windows, or
// nil when they are evaluated in memory.
func (c *Catalog) windowStreamFor(stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef) *windowStream {
	if windowStreamOff.Load() || table == nil || stmt.Distinct || len(stmt.GroupBy) > 0 || stmt.Having != nil {
		return nil
	}
	ws := &windowStream{cat: c, width: len(selectCols)}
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
			ws.cols = append(ws.cols, i)
			ws.funcs = append(ws.funcs, we.Function)
		case "COUNT", "SUM", "AVG", "MIN", "MAX":
			a := &windowStreamAgg{col: i, fn: we.Function}
			if we.Frame != nil || len(we.Args) > 1 || (len(we.Args) == 0 && a.fn != "COUNT") {
				return nil
			}
			if len(we.Args) == 0 {
				a.star = true
			} else if _, ok := we.Args[0].(*query.StarExpr); ok {
				if a.fn != "COUNT" {
					return nil
				}
				a.star = true
			} else {
				a.arg = we.Args[0]
			}
			ws.aggs = append(ws.aggs, a)
		default:
			return nil
		}
		if ws.we == nil {
			ws.we = we
		} else if !sameWindowKeys(ws.we, we) || (len(ws.aggs) > 0 && we.Frame != nil) {
			return nil
		}
		windowNames[strings.ToLower(ci.name)] = true
	}
	if ws.we == nil {
		return nil
	}
	for _, e := range ws.we.PartitionBy {
		if !c.streamableWindowExpr(e, table, windowNames) {
			return nil
		}
	}
	for _, ob := range ws.we.OrderBy {
		if ob == nil || !c.streamableWindowExpr(ob.Expr, table, windowNames) {
			return nil
		}
	}
	for _, a := range ws.aggs {
		if a.arg != nil && !c.streamableWindowExpr(a.arg, table, windowNames) {
			return nil
		}
		we := selectCols[a.col].windowExpr
		a.proto = c.windowAccumulator(we, table)
		if a.arg != nil {
			a.fold = c.windowExprFolds(a.arg, selectCols, table)
		}
		a.reset()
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

// streamableWindowExpr reports a window key or argument the stream
// evaluates as the in-memory pass does: a column of table naming no
// window result, or a deterministic expression without subqueries or
// variables whose names are no window results (an expression is
// evaluated on the table row).
func (c *Catalog) streamableWindowExpr(e query.Expression, table *TableDef, windowNames map[string]bool) bool {
	switch e.(type) {
	case *query.Identifier, *query.QualifiedIdentifier:
		return plainWindowColumn(e, table, windowNames)
	case nil:
		return false
	}
	if kind, _ := c.storedExprViolation(e); kind != "" {
		return false
	}
	ok := true
	var walk func(v reflect.Value, depth int)
	walk = func(v reflect.Value, depth int) {
		if !ok {
			return
		}
		if depth > 64 {
			ok = false
			return
		}
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.Identifier:
				ok = !windowNames[strings.ToLower(x.Name)]
				return
			case *query.QualifiedIdentifier:
				ok = !windowNames[strings.ToLower(x.Column)]
				return
			case query.PredicateFunc:
				ok = false
				return
			}
			walk(v.Elem(), depth+1)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i), depth+1)
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i), depth+1)
			}
		case reflect.Func:
			ok = false
		}
	}
	walk(reflect.ValueOf(e), 0)
	return ok
}

// extend returns the result row followed by its window keys and its
// aggregates' arguments, as evaluateWindowFunctions computes them.
func (ws *windowStream) extend(c *Catalog, row, fullRow []interface{}, selectCols []selectColInfo, table *TableDef, args []interface{}) []interface{} {
	np, no := len(ws.we.PartitionBy), len(ws.we.OrderBy)
	out := make([]interface{}, ws.width, ws.width+np+1+no+len(ws.aggs))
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
	for _, a := range ws.aggs {
		var v interface{}
		if a.arg != nil {
			v = c.evalWindowExprOnRow(a.arg, row, selectCols, table, args, fullRow)
		}
		out = append(out, v)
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
		o.keyStrings = make([]bool, n)
		o.keyStrings[np] = true // the partition's key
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
	ws.held, ws.heldBytes, ws.spilling = nil, 0, false
	ws.dropSpool()
}

// dropSpool removes the peer group spool's scratch file.
func (ws *windowStream) dropSpool() {
	if ws.spool != nil {
		ws.spool.close()
		ws.spool = nil
	}
}

// push takes the next sorted row: its ranking values are set, and it is
// passed to out at once, or, with aggregates, when its peer group ends
// (push of a row of the next group, or flush). true from out stops.
func (ws *windowStream) push(row []interface{}, out func([]interface{}) (bool, error)) (bool, error) {
	np, no := len(ws.we.PartitionBy), len(ws.we.OrderBy)
	at := ws.width
	part := ""
	if np > 0 {
		part, _ = row[at+np].(string)
		at += np + 1
	}
	ord := row[at : at+no]
	newPart := !ws.started || part != ws.part
	newPeer := newPart
	if !newPart {
		for j := range ord {
			if compareValues(ws.prev[j], ord[j]) != 0 {
				newPeer = true
				break
			}
		}
	}
	if newPeer && len(ws.aggs) > 0 {
		if stop, err := ws.flush(out); stop || err != nil {
			return stop, err
		}
	}
	if newPart {
		ws.started, ws.part = true, part
		ws.n, ws.rank, ws.dense = 0, 1, 1
		for _, a := range ws.aggs {
			a.reset()
		}
	} else if newPeer {
		ws.rank = ws.n + 1
		ws.dense++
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
	if len(ws.aggs) == 0 {
		return out(row)
	}
	vals := row[at+no:]
	for i, a := range ws.aggs {
		a.add(vals[i])
	}
	return false, ws.hold(row)
}

// hold keeps a row of the current peer group, in the spool once the
// group's rows pass sortSpillBytes.
func (ws *windowStream) hold(row []interface{}) error {
	if ws.spilling {
		ws.one = append(ws.one[:0], row)
		return ws.spool.add(nil, ws.one)
	}
	ws.held = append(ws.held, row)
	ws.heldBytes += heldRowBytes(row)
	if limit := sortSpillBytes.Load(); limit <= 0 || ws.heldBytes < limit || ws.noSpool {
		return nil
	}
	if ws.spool == nil {
		sp, ok, err := ws.cat.newRowSpool(nil, "win")
		if err != nil {
			return err
		}
		if !ok {
			ws.noSpool = true // no scratch files: held in memory
			return nil
		}
		ws.spool = sp
	}
	windowGroupSpills.Add(1)
	if err := ws.spool.add(nil, ws.held); err != nil {
		return err
	}
	ws.held, ws.heldBytes, ws.spilling = nil, 0, true
	return nil
}

// flush passes the held peer group's rows to out with the aggregates'
// values.
func (ws *windowStream) flush(out func([]interface{}) (bool, error)) (bool, error) {
	if len(ws.aggs) == 0 {
		return false, nil
	}
	vals := make([]interface{}, len(ws.aggs))
	for i, a := range ws.aggs {
		vals[i] = a.value()
	}
	set := func(row []interface{}) (bool, error) {
		for i, a := range ws.aggs {
			row[a.col] = vals[i]
		}
		return out(row)
	}
	spilled := ws.spilling
	held := ws.held
	ws.held, ws.heldBytes, ws.spilling = nil, 0, false
	if spilled {
		stop, err := ws.spool.each(set)
		if stop || err != nil {
			return stop, err
		}
		ws.spool.truncate()
	}
	for _, row := range held {
		if stop, err := set(row); stop || err != nil {
			return stop, err
		}
	}
	return false, nil
}

var windowGroupSpills atomic.Int64

// WindowGroupSpillCount is the number of peer groups of streamed window
// aggregates that went to a scratch file.
func WindowGroupSpillCount() int64 { return windowGroupSpills.Load() }

// each passes the spooled rows to fn in order (true stops).
func (s *rowSpool) each(fn func([]interface{}) (bool, error)) (bool, error) {
	if err := s.w.Flush(); err != nil {
		return false, err
	}
	r := bufio.NewReaderSize(io.NewSectionReader(s.file, 0, s.size), 64<<10)
	for {
		row, err := readSortRow(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return false, err
		}
		if stop, err := fn(row); stop || err != nil {
			return stop, err
		}
	}
	for _, row := range s.mem {
		if stop, err := fn(row); stop || err != nil {
			return stop, err
		}
	}
	return false, nil
}

// truncate empties the spool for reuse.
func (s *rowSpool) truncate() {
	s.size, s.mem = 0, nil
	s.w.Reset(s)
}
