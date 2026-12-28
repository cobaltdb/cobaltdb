package catalog

import (
	"bufio"
	"errors"
	"io"
	"reflect"
	"strconv"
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
//
// LAG, LEAD (an offset literal of at most maxWindowStreamShift, any
// frame), FIRST_VALUE, LAST_VALUE and NTH_VALUE (a literal row number;
// no frame) stream as well: each row also carries the function's
// argument (and LAG/LEAD's default, evaluated on the row itself, as
// evalWindowOffsetFunc does). FIRST_VALUE and LAG read the partition's
// first value and the last n values as the rows pass (windowStreamShift);
// LAST_VALUE and NTH_VALUE are held with the peer group like the
// aggregates; LEAD rows wait in a queue of n rows for the row n ahead,
// and the queue's rows take the default when their partition ends. SELECT
// id, LAG(c) OVER (ORDER BY k) over 1M rows peaked at 826 MB.
//
// NTILE (a literal bucket count), PERCENT_RANK and CUME_DIST need the
// partition's row count: the partition's rows are held (windowHold,
// spooled past sortSpillBytes like a peer group) with a count in the
// function's column - the row's position, its rank, or the rows through
// its peer group's end (CUME_DIST holds the peer group first) - which
// windowStreamPart.value turns into the value once the partition ends.
// SELECT id, NTILE(10) OVER (ORDER BY k) over 1M rows peaked at 628 MB.
//
// Several windows stream as a chain: evaluateWindowFunctions sorts the rows
// for each window column in turn, stably over the previous order, so each
// run of columns over the same window is a stage with its own sortedScan,
// fed by the stage before. Every window's keys and arguments are computed
// once, from the table row, into one extended row (extendWindows: the last
// stage's columns first, so a stage drops its own by cutting the row at
// windowStream.base).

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
	shifts []*windowStreamShift
	width  int // select columns; the keys follow them, then the arguments
	base   int // where this window's keys start (a query's windows share one extended row)
	pFolds []foldKind
	oFolds []foldKind

	// While the sorted rows are passed on.
	started        bool
	part           string
	prev           []interface{}
	n, rank, dense int64
	group          windowHold // the peer group's rows (peerHold)
	peerHold       bool       // aggregates or CUME_DIST: rows wait for their peer group's end
	parts          []*windowStreamPart
	partRows       windowHold      // the partition's rows (parts)
	partKey        string          // the partition of partRows' rows
	leadQ          [][]interface{} // rows waiting for their LEAD values
	leadPart       string          // the partition of leadQ's rows
	maxLead        int             // the largest LEAD offset
	lead           bool            // a LEAD function (maxLead may be 0)
	partAggs       int             // aggregates known at the partition's end (windowStreamAgg.whole, suffix)
}

// windowStreamPart is an NTILE, PERCENT_RANK or CUME_DIST function of a
// streamed window: it needs the partition's row count, so the
// partition's rows are held until it ends (windowStream.partRows), each
// with its own count in the function's column - its position (NTILE),
// its rank (PERCENT_RANK) or the rows through its last peer (CUME_DIST).
type windowStreamPart struct {
	col     int    // select position
	fn      string // NTILE, PERCENT_RANK or CUME_DIST
	buckets int64  // NTILE's
}

// value is the function's value for a row with count v in a partition of
// n rows, as evalWindowRankFunc and evalWindowOffsetFunc compute it.
func (p *windowStreamPart) value(v, n int64) interface{} {
	switch p.fn {
	case "PERCENT_RANK":
		if n > 1 {
			return float64(v-1) / float64(n-1)
		}
		return float64(0)
	case "CUME_DIST":
		return float64(v) / float64(n)
	}
	// NTILE: n/buckets rows a bucket, the first n%buckets one more
	// (with more buckets than rows, base is 0 and every row is in
	// the first branch).
	base, rem := n/p.buckets, n%p.buckets
	large := rem * (base + 1) // rows in the larger buckets
	i := v - 1
	if i < large {
		return i/(base+1) + 1
	}
	return rem + (i-large)/base + 1
}

// windowHold holds rows in order: in memory, then in a scratch-file
// spool once they pass sortSpillBytes.
type windowHold struct {
	cat      *Catalog
	rows     [][]interface{}
	bytes    int64
	n        int64 // rows held
	spool    *rowSpool
	spilling bool // the rows are in the spool
	noSpool  bool // no scratch files
	one      [][]interface{}
}

func (h *windowHold) add(row []interface{}) error {
	h.n++
	if h.spilling {
		h.one = append(h.one[:0], row)
		return h.spool.add(nil, h.one)
	}
	h.rows = append(h.rows, row)
	h.bytes += heldRowBytes(row)
	if limit := sortSpillBytes.Load(); limit <= 0 || h.bytes < limit || h.noSpool {
		return nil
	}
	if h.spool == nil {
		sp, ok, err := h.cat.newRowSpool(nil, "win")
		if err != nil {
			return err
		}
		if !ok {
			h.noSpool = true // no scratch files: held in memory
			return nil
		}
		h.spool = sp
	}
	windowGroupSpills.Add(1)
	if err := h.spool.add(nil, h.rows); err != nil {
		return err
	}
	h.rows, h.bytes, h.spilling = nil, 0, true
	return nil
}

// take passes the held rows to fn in order and empties the hold (true
// from fn stops).
func (h *windowHold) take(fn func([]interface{}) (bool, error)) (bool, error) {
	spilled, rows := h.spilling, h.rows
	h.rows, h.bytes, h.n, h.spilling = nil, 0, 0, false
	if spilled {
		stop, err := h.spool.each(fn)
		if stop || err != nil {
			return stop, err
		}
		h.spool.truncate()
	}
	for _, row := range rows {
		if stop, err := fn(row); stop || err != nil {
			return stop, err
		}
	}
	return false, nil
}

// drop forgets the rows and removes the spool's scratch file.
func (h *windowHold) drop() {
	h.rows, h.bytes, h.n, h.spilling = nil, 0, 0, false
	if h.spool != nil {
		h.spool.close()
		h.spool = nil
	}
}

// maxWindowStreamShift bounds a streamed LAG/LEAD offset: LEAD holds that
// many rows, LAG that many values.
const maxWindowStreamShift = 4096

// windowStreamShift is a LAG, LEAD or FIRST_VALUE function of a streamed
// window: its argument and default are the extended row's values at
// at and at+1.
type windowStreamShift struct {
	col   int    // select position
	fn    string // LAG, LEAD or FIRST_VALUE
	n     int    // the offset
	arg   query.Expression
	def   query.Expression // LAG/LEAD's default, or nil
	at    int
	ring  []interface{} // LAG: the partition's last n+1 values
	first interface{}   // FIRST_VALUE: the partition's first value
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
	ext   interface{} // MIN/MAX so far; LAST_VALUE's, NTH_VALUE's value
	nth   int64       // NTH_VALUE's row number
	// running: a ROWS frame from the partition's start to the current row,
	// whose value is each row's own, not its peer group's.
	running bool
	// whole: a frame of the whole partition (UNBOUNDED PRECEDING to
	// UNBOUNDED FOLLOWING): the value is the partition's, known at its end,
	// when the held rows get final (windowStream.partRows).
	whole bool
	final interface{}
	// suffix: a ROWS frame from a row-counted start (n PRECEDING, CURRENT
	// ROW, m FOLLOWING) to UNBOUNDED FOLLOWING. The partition's argument
	// values are kept (vals) and its rows held; at its end every row's
	// value is worked out from the last row back (finishSuffix, results).
	suffix  bool
	vals    []interface{}
	results []interface{}
	// slide: a ROWS frame [row+sOff, row+eOff] with bounds counted in rows
	// (n PRECEDING, CURRENT ROW, m FOLLOWING); ring holds the partition's
	// argument values by position and each row's frame is added from it in
	// row order, as evalWindowAggFrame does. A frame ending after the row
	// (delay = eOff > 0) is set once the row delay rows ahead is read
	// (windowStream.emit); the others in push. A slide is also running: its
	// value is the row's own.
	slide bool
	sOff  int
	eOff  int
	delay int
	epos  int // delayed: rows of the partition read by emit
	ring  []interface{}
}

// frameAt sets the aggregate to the frame of the partition's t-th row (0-based)
// from the ring, whose newest position is hi (the partition's last row at
// its end).
func (a *windowStreamAgg) frameAt(t, hi int) {
	a.reset()
	for j := max(0, t+a.sOff); j <= min(t+a.eOff, hi); j++ {
		a.add(a.ring[j%len(a.ring)])
	}
}

// keep stores the argument value of the partition's pos-th row.
func (a *windowStreamAgg) keep(v interface{}, pos int) {
	if a.ring == nil {
		a.ring = make([]interface{}, max(-a.sOff, 0)+a.delay+1)
	}
	a.ring[pos%len(a.ring)] = v
}

// slideRow sets the aggregate to the frame of the partition's pos-th row
// (0-based) whose argument value is v, for a frame ending at or before it.
func (a *windowStreamAgg) slideRow(v interface{}, pos int) {
	a.keep(v, pos)
	a.frameAt(pos, pos)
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
	case "FIRST_VALUE": // framed only
		if a.count++; a.count == 1 {
			a.ext = v
		}
	case "LAST_VALUE":
		a.ext = v
	case "NTH_VALUE":
		if a.count++; a.count == a.nth {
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
	return a.ext // NTH_VALUE: NULL until the frame reaches the nth row
}

// setFrame gives the aggregate its frame (nil: the default, ended by the
// peer group) and reports whether the frame streams.
func (ws *windowStream) setFrame(a *windowStreamAgg, f *query.WindowFrame) bool {
	if f == nil {
		return true
	}
	a.running = runningRowsFrame(f)
	if wholeFrame(f) {
		a.whole = true
		ws.partAggs++
		return true
	}
	if sOff, ok := suffixRowsFrame(f); ok {
		a.suffix, a.sOff = true, sOff
		ws.partAggs++
		return true
	}
	if sOff, eOff, ok := slidingRowsFrame(f); ok {
		a.slide, a.running, a.sOff, a.eOff, a.delay = true, true, sOff, eOff, max(eOff, 0)
		if a.delay > 0 {
			ws.lead, ws.maxLead = true, max(ws.maxLead, a.delay)
		}
	}
	return a.running
}

// runningRowsFrame reports a ROWS frame from UNBOUNDED PRECEDING to the
// current row (written ROWS UNBOUNDED PRECEDING or ... BETWEEN UNBOUNDED
// PRECEDING AND CURRENT ROW): each row's value covers the rows before it
// in the sorted order, peers after it excluded.
func runningRowsFrame(f *query.WindowFrame) bool {
	return f != nil && f.Mode == "ROWS" && f.Start != nil && f.Start.Type == "UNBOUNDED_PRECEDING" &&
		(f.End == nil || f.End.Type == "CURRENT_ROW")
}

// slidingRowsFrame reports a ROWS frame with row-counted bounds (n
// PRECEDING, CURRENT ROW, m FOLLOWING, each at most maxWindowStreamShift
// rows away, the start not after the end), returning the bounds' offsets
// from the current row.
func slidingRowsFrame(f *query.WindowFrame) (sOff, eOff int, ok bool) {
	if f == nil || f.Mode != "ROWS" || f.Start == nil {
		return 0, 0, false
	}
	bound := func(b *query.WindowFrameBound) (int, bool) {
		if b == nil || b.Type == "CURRENT_ROW" {
			return 0, true
		}
		if b.Offset < 0 || b.Offset > maxWindowStreamShift || b.Fraction != 0 || b.Unit != "" {
			return 0, false
		}
		switch b.Type {
		case "PRECEDING":
			return -b.Offset, true
		case "FOLLOWING":
			return b.Offset, true
		}
		return 0, false
	}
	if sOff, ok = bound(f.Start); !ok {
		return 0, 0, false
	}
	if eOff, ok = bound(f.End); !ok {
		return 0, 0, false
	}
	return sOff, eOff, sOff <= eOff
}

// defaultRangeFrame reports a RANGE frame from UNBOUNDED PRECEDING to the
// current row (peers included), which is the frame a window with no frame
// clause has: it is evaluated as one.
func defaultRangeFrame(f *query.WindowFrame) bool {
	return f != nil && f.Mode == "RANGE" && f.Start != nil && f.Start.Type == "UNBOUNDED_PRECEDING" &&
		(f.End == nil || f.End.Type == "CURRENT_ROW")
}

// wholeFrame reports a frame of the whole partition, from UNBOUNDED
// PRECEDING to UNBOUNDED FOLLOWING (ROWS or RANGE: the same rows).
func wholeFrame(f *query.WindowFrame) bool {
	return f != nil && (f.Mode == "ROWS" || f.Mode == "RANGE") && f.Start != nil && f.Start.Type == "UNBOUNDED_PRECEDING" &&
		f.End != nil && f.End.Type == "UNBOUNDED_FOLLOWING"
}

// suffixRowsFrame reports a ROWS frame from n PRECEDING, CURRENT ROW or m
// FOLLOWING (at most maxWindowStreamShift rows away) to UNBOUNDED
// FOLLOWING, returning the start's offset from the current row.
func suffixRowsFrame(f *query.WindowFrame) (int, bool) {
	if f == nil || f.Mode != "ROWS" || f.Start == nil || f.End == nil || f.End.Type != "UNBOUNDED_FOLLOWING" {
		return 0, false
	}
	b := f.Start
	if b.Type == "CURRENT_ROW" {
		return 0, true
	}
	if b.Offset < 0 || b.Offset > maxWindowStreamShift || b.Fraction != 0 || b.Unit != "" {
		return 0, false
	}
	switch b.Type {
	case "PRECEDING":
		return -b.Offset, true
	case "FOLLOWING":
		return b.Offset, true
	}
	return 0, false
}

// finishSuffix works out the values of a suffix frame for the partition
// whose argument values are a.vals, one per row into a.results. COUNT,
// SUM and AVG add the values from the last row back (SUM and AVG only of
// exact columns, exactSumArg, whose sums do not depend on the order);
// MIN and MAX keep the earliest of equal values, as a forward pass does.
func (a *windowStreamAgg) finishSuffix() {
	n := len(a.vals)
	res := a.results[:0]
	for t := 0; t < n; t++ {
		res = append(res, nil)
	}
	switch a.fn {
	case "FIRST_VALUE", "LAST_VALUE", "NTH_VALUE":
		for t := 0; t < n; t++ {
			st := max(t+a.sOff, 0)
			if st >= n {
				continue
			}
			switch a.fn {
			case "FIRST_VALUE":
				res[t] = a.vals[st]
			case "LAST_VALUE":
				res[t] = a.vals[n-1]
			case "NTH_VALUE":
				if a.nth >= 1 && a.nth <= int64(n-st) {
					res[t] = a.vals[st+int(a.nth)-1]
				}
			}
		}
	default:
		suf := make([]interface{}, n+1) // suf[st]: the frame [st, n-1]
		a.reset()
		suf[n] = a.value()
		for st := n - 1; st >= 0; st-- {
			v := a.vals[st]
			switch a.fn {
			case "MIN":
				if v != nil && (a.ext == nil || minMaxCompare(a.fold, v, a.ext) <= 0) {
					a.ext = v
				}
			case "MAX":
				if v != nil && (a.ext == nil || minMaxCompare(a.fold, v, a.ext) >= 0) {
					a.ext = v
				}
			default:
				a.add(v)
			}
			suf[st] = a.value()
		}
		for t := 0; t < n; t++ {
			res[t] = suf[min(max(t+a.sOff, 0), n)]
		}
	}
	a.results = res
	clear(a.vals)
	a.vals = a.vals[:0]
	a.reset()
}

// partitionEnded sets the values known at the partition's end: whole
// frames' and suffix frames'.
func (ws *windowStream) partitionEnded() {
	for _, a := range ws.aggs {
		if a.whole {
			a.final = a.value()
		} else if a.suffix {
			a.finishSuffix()
		}
	}
}

// holdsPartition reports whether the partition's rows wait for its end.
func (ws *windowStream) holdsPartition() bool {
	return len(ws.parts) > 0 || ws.partAggs > 0
}

// streamableRowsFrame reports a frame whose rows' values are their own.
func streamableRowsFrame(f *query.WindowFrame) bool {
	_, _, ok := slidingRowsFrame(f)
	if ok || runningRowsFrame(f) || wholeFrame(f) {
		return true
	}
	_, ok = suffixRowsFrame(f)
	return ok
}

// windowLiteralInt returns the value of an integer literal (a window
// function's offset or row number), or false.
func windowLiteralInt(e query.Expression) (int64, bool) {
	lit, ok := e.(*query.NumberLiteral)
	if !ok || lit.Raw == "" {
		return 0, false
	}
	for i := 0; i < len(lit.Raw); i++ {
		if lit.Raw[i] < '0' || lit.Raw[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(lit.Raw, 10, 64)
	return n, err == nil
}

// windowStreamFor returns the streamed evaluation of stmt's windows, one
// stage per run of window functions over the same window (evaluateWindowFunctions
// sorts the rows for each window column in turn, stably over the previous
// order, so a run is one sort), or nil when they are evaluated in memory.
func (c *Catalog) windowStreamFor(stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef) []*windowStream {
	if windowStreamOff.Load() || table == nil || stmt.Distinct || len(stmt.GroupBy) > 0 || stmt.Having != nil {
		return nil
	}
	if _, ok := emptyWindowsSortFirst(stmt, selectCols); ok {
		return nil // the rows meet the windows in ORDER BY order (emptyWindowsPreSort)
	}
	if !filesortTiesOff && updateSetSequential() && len(stmt.Joins) == 0 &&
		c.estimatedTableRows(table)*int64(8+32*len(selectCols)) <= filesortSortBufferBytes {
		// A table whose rows fit MySQL's sort buffer: evaluated in memory,
		// where the windows' sorts leave ties as filesort does
		// (windowFilesortOrder).
		return nil
	}
	var stages []*windowStream
	var ws *windowStream
	windowNames := map[string]bool{}
	for _, ci := range selectCols {
		if len(ci.embeddedWindows) > 0 || ci.isAggregate || ci.hasEmbeddedAgg {
			return nil
		}
	}
	// The stages run in MySQL's window order (windowEvalOrder): the rows
	// come out in the last stage's order.
	evalOrder, _ := windowEvalOrder(selectCols)
	for _, i := range evalOrder {
		ci := selectCols[i]
		we := ci.windowExpr
		if we == nil || we.Filter != nil {
			return nil
		}
		if defaultRangeFrame(we.Frame) {
			plain := *we
			plain.Frame = nil
			we = &plain
		}
		if ws == nil || !sameWindowKeys(ws.we, we) {
			ws = &windowStream{cat: c, width: len(selectCols), we: we}
			stages = append(stages, ws)
		}
		kind := we.Function
		if kind == "FIRST_VALUE" && we.Frame != nil {
			kind = "FRAMED_FIRST_VALUE" // an aggregate over the frame, not a shift
		}
		switch kind {
		case "ROW_NUMBER", "RANK", "DENSE_RANK":
			ws.cols = append(ws.cols, i)
			ws.funcs = append(ws.funcs, we.Function)
		case "COUNT", "SUM", "AVG", "MIN", "MAX":
			a := &windowStreamAgg{col: i, fn: we.Function}
			if !ws.setFrame(a, we.Frame) {
				return nil
			}
			if len(we.Args) > 1 || (len(we.Args) == 0 && a.fn != "COUNT") {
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
		case "LAST_VALUE", "NTH_VALUE", "FRAMED_FIRST_VALUE":
			a := &windowStreamAgg{col: i, fn: we.Function}
			if len(we.Args) != map[string]int{"LAST_VALUE": 1, "NTH_VALUE": 2, "FIRST_VALUE": 1}[we.Function] || !ws.setFrame(a, we.Frame) {
				return nil
			}
			if a.fn == "NTH_VALUE" {
				n, ok := windowLiteralInt(we.Args[1])
				if !ok || n < 1 {
					return nil
				}
				a.nth = n
			}
			a.arg = we.Args[0]
			ws.aggs = append(ws.aggs, a)
		case "NTILE", "PERCENT_RANK", "CUME_DIST":
			pt := &windowStreamPart{col: i, fn: we.Function}
			if pt.fn == "NTILE" {
				n, ok := int64(0), len(we.Args) == 1
				if ok {
					n, ok = windowLiteralInt(we.Args[0])
				}
				if !ok || n < 1 {
					return nil
				}
				pt.buckets = n
			} else if len(we.Args) != 0 {
				return nil
			}
			if pt.fn == "CUME_DIST" {
				ws.peerHold = true
			}
			ws.parts = append(ws.parts, pt)
		case "LAG", "LEAD", "FIRST_VALUE":
			sh := &windowStreamShift{col: i, fn: we.Function, n: 1}
			if len(we.Args) == 0 || len(we.Args) > 3 || (sh.fn == "FIRST_VALUE" && (len(we.Args) != 1 || we.Frame != nil)) {
				return nil
			}
			sh.arg = we.Args[0]
			if len(we.Args) >= 2 {
				n, ok := windowLiteralInt(we.Args[1])
				if !ok || n > maxWindowStreamShift {
					return nil
				}
				sh.n = int(n)
			}
			if len(we.Args) == 3 {
				sh.def = we.Args[2]
			}
			if sh.fn == "LEAD" {
				ws.lead, ws.maxLead = true, max(ws.maxLead, sh.n)
			}
			ws.shifts = append(ws.shifts, sh)
		default:
			return nil
		}
		if ws.we == nil {
			ws.we = we
		} else if !sameWindowKeys(ws.we, we) || (len(ws.aggs) > 0 && we.Frame != nil && we.Function != "LAG" && we.Function != "LEAD" && !streamableRowsFrame(we.Frame)) {
			return nil
		}
		windowNames[strings.ToLower(ci.name)] = true
	}
	if len(stages) == 0 {
		return nil
	}
	base := len(selectCols)
	for i := len(stages) - 1; i >= 0; i-- {
		stages[i].base = base
		if !c.finishWindowStage(stages[i], selectCols, table, windowNames) {
			return nil
		}
		base += stages[i].extLen()
	}
	return stages
}

// finishWindowStage checks a stage's keys and arguments and prepares its
// accumulators.
func (c *Catalog) finishWindowStage(ws *windowStream, selectCols []selectColInfo, table *TableDef, windowNames map[string]bool) bool {
	ws.peerHold = ws.peerHold || len(ws.aggs) > 0
	ws.group.cat, ws.partRows.cat = c, c
	for _, e := range ws.we.PartitionBy {
		if !c.streamableWindowExpr(e, table, windowNames) {
			return false
		}
	}
	for _, ob := range ws.we.OrderBy {
		if ob == nil || !c.streamableWindowExpr(ob.Expr, table, windowNames) {
			return false
		}
	}
	for _, a := range ws.aggs {
		if a.arg != nil && !c.streamableWindowExpr(a.arg, table, windowNames) {
			return false
		}
		we := selectCols[a.col].windowExpr
		a.proto = c.windowAccumulator(we, table)
		if a.suffix && (a.fn == "SUM" || a.fn == "AVG") && !exactSumArg(a.arg, table) {
			return false // a float sum depends on the order it is added in
		}
		if a.arg != nil {
			a.fold = c.windowExprFolds(a.arg, selectCols, table)
		}
		a.reset()
	}
	for _, sh := range ws.shifts {
		if !c.streamableWindowExpr(sh.arg, table, windowNames) || (sh.def != nil && !c.streamableWindowExpr(sh.def, table, windowNames)) {
			return false
		}
	}
	for _, k := range windowOrderJSONKinds(ws.we, selectCols, table) {
		if k != 0 {
			return false // JSON order and peer keys
		}
	}
	ws.pFolds = c.windowExprsFold(ws.we.PartitionBy, selectCols, table)
	ws.oFolds = c.windowOrderFolds(ws.we, selectCols, table)
	return true
}

// exactSumArg reports a SUM/AVG argument that is a column whose sums do
// not depend on the order its values are added in (exactSumColumnDef).
func exactSumArg(e query.Expression, table *TableDef) bool {
	id, ok := e.(*query.Identifier)
	if !ok || table == nil {
		return false
	}
	for _, col := range table.Columns {
		if strings.EqualFold(col.Name, id.Name) {
			return exactSumColumnDef(col)
		}
	}
	return false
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

// extLen is the number of columns appendExt adds.
func (ws *windowStream) extLen() int {
	n := len(ws.we.OrderBy) + len(ws.aggs) + 2*len(ws.shifts)
	if len(ws.we.PartitionBy) > 0 {
		n += len(ws.we.PartitionBy) + 1
	}
	return n
}

// extendWindows returns the result row followed by each window's
// extension, the last window's first (a window's stage passes on the row
// up to its own keys, windowStream.base), as evaluateWindowFunctions
// computes them.
func extendWindows(stages []*windowStream, c *Catalog, row, fullRow []interface{}, selectCols []selectColInfo, table *TableDef, args []interface{}) []interface{} {
	w := stages[0]
	out := make([]interface{}, w.width, w.base+w.extLen())
	copy(out, row)
	for i := len(stages) - 1; i >= 0; i-- {
		out = stages[i].appendExt(out, c, row, fullRow, selectCols, table, args)
	}
	return out
}

// appendExt appends the window's keys, its aggregates' arguments and its
// shifts' arguments and defaults, computed from the result row.
func (ws *windowStream) appendExt(out []interface{}, c *Catalog, row, fullRow []interface{}, selectCols []selectColInfo, table *TableDef, args []interface{}) []interface{} {
	np := len(ws.we.PartitionBy)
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
	for _, sh := range ws.shifts {
		sh.at = len(out)
		var d interface{}
		if sh.def != nil {
			d = c.evalWindowExprOnRow(sh.def, row, selectCols, table, args, fullRow)
		}
		out = append(out, c.evalWindowExprOnRow(sh.arg, row, selectCols, table, args, fullRow), d)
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
		o.colIdxs[i] = ws.base + i
	}
	return o
}

// reset starts a pass over the sorted rows.
func (ws *windowStream) reset() {
	ws.started, ws.part, ws.prev = false, "", nil
	ws.leadQ, ws.leadPart, ws.partKey = nil, "", ""
	for _, a := range ws.aggs {
		a.epos = 0
		clear(a.vals)
		a.vals, a.results = a.vals[:0], nil
	}
	ws.dropSpool()
}

// dropSpool drops the held rows and their scratch files.
func (ws *windowStream) dropSpool() {
	ws.group.drop()
	ws.partRows.drop()
}

// push takes the next sorted row: its ranking values are set, and it is
// passed to out at once, or, with aggregates, when its peer group ends
// (push of a row of the next group, or flush). true from out stops.
func (ws *windowStream) push(row []interface{}, out func([]interface{}) (bool, error)) (bool, error) {
	np, no := len(ws.we.PartitionBy), len(ws.we.OrderBy)
	at := ws.base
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
	if newPeer && ws.peerHold {
		if stop, err := ws.flushGroup(out); stop || err != nil {
			return stop, err
		}
	}
	if newPart {
		ws.started, ws.part = true, part
		ws.n, ws.rank, ws.dense = 0, 1, 1
		ws.partitionEnded() // the previous partition just ended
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
	for _, sh := range ws.shifts {
		v := row[sh.at]
		switch sh.fn {
		case "FIRST_VALUE":
			if ws.n == 1 {
				sh.first = v
			}
			row[sh.col] = sh.first
		case "LAG":
			if sh.ring == nil {
				sh.ring = make([]interface{}, sh.n+1)
			}
			pos := int(ws.n - 1)
			sh.ring[pos%len(sh.ring)] = v
			if pos >= sh.n {
				row[sh.col] = sh.ring[(pos-sh.n)%len(sh.ring)]
			} else {
				row[sh.col] = row[sh.at+1]
			}
		}
	}
	for _, pt := range ws.parts {
		switch pt.fn {
		case "NTILE":
			row[pt.col] = ws.n
		case "PERCENT_RANK":
			row[pt.col] = ws.rank
		}
	}
	if !ws.peerHold {
		return ws.toPart(row, out)
	}
	vals := row[at+no:]
	for i, a := range ws.aggs {
		if a.slide {
			if a.delay == 0 {
				a.slideRow(vals[i], int(ws.n-1))
				row[a.col] = a.value()
			}
			continue
		}
		if a.suffix {
			a.vals = append(a.vals, vals[i])
			continue
		}
		a.add(vals[i])
		if a.running {
			row[a.col] = a.value()
		}
	}
	return false, ws.group.add(row)
}

// toPart passes a row on: at once, or, with NTILE, PERCENT_RANK or
// CUME_DIST, once its partition has ended.
func (ws *windowStream) toPart(row []interface{}, out func([]interface{}) (bool, error)) (bool, error) {
	if !ws.holdsPartition() {
		return ws.emit(row, out)
	}
	part := ""
	if np := len(ws.we.PartitionBy); np > 0 {
		part, _ = row[ws.base+np].(string)
	}
	if ws.partRows.n > 0 && part != ws.partKey {
		if stop, err := ws.flushPart(out); stop || err != nil {
			return stop, err
		}
	}
	ws.partKey = part
	return false, ws.partRows.add(row)
}

// flushPart passes the held partition's rows on with their NTILE,
// PERCENT_RANK and CUME_DIST values.
func (ws *windowStream) flushPart(out func([]interface{}) (bool, error)) (bool, error) {
	if !ws.holdsPartition() {
		return false, nil
	}
	n := ws.partRows.n
	k := 0
	return ws.partRows.take(func(row []interface{}) (bool, error) {
		for _, pt := range ws.parts {
			v, _ := row[pt.col].(int64)
			row[pt.col] = pt.value(v, n)
		}
		for _, a := range ws.aggs {
			if a.whole {
				row[a.col] = a.final
			} else if a.suffix {
				row[a.col] = a.results[k]
			}
		}
		k++
		return ws.emit(row, out)
	})
}

// emit passes a row on: at once, or, with LEAD functions, once the row
// its largest offset reaches has come (or its partition ended).
func (ws *windowStream) emit(row []interface{}, out func([]interface{}) (bool, error)) (bool, error) {
	if !ws.lead {
		return out(row)
	}
	part := ""
	if np := len(ws.we.PartitionBy); np > 0 {
		part, _ = row[ws.base+np].(string)
	}
	if len(ws.leadQ) > 0 && part != ws.leadPart {
		if stop, err := ws.drainLead(out); stop || err != nil {
			return stop, err
		}
	}
	ws.leadPart = part
	ws.leadQ = append(ws.leadQ, row)
	pos := len(ws.leadQ) - 1
	for _, sh := range ws.shifts {
		if sh.fn == "LEAD" && pos >= sh.n {
			ws.leadQ[pos-sh.n][sh.col] = row[sh.at]
		}
	}
	for i, a := range ws.aggs {
		if !a.slide || a.delay == 0 {
			continue
		}
		p := a.epos
		a.epos++
		a.keep(row[ws.aggValCol(i)], p)
		if p >= a.delay {
			a.frameAt(p-a.delay, p)
			ws.leadQ[pos-a.delay][a.col] = a.value()
		}
	}
	if len(ws.leadQ) <= ws.maxLead {
		return false, nil
	}
	front := ws.leadQ[0]
	ws.leadQ[0] = nil
	ws.leadQ = ws.leadQ[1:]
	return out(front)
}

// aggValCol is the position of the i-th aggregate's argument value in an
// extended row.
func (ws *windowStream) aggValCol(i int) int {
	at := ws.base
	if np := len(ws.we.PartitionBy); np > 0 {
		at += np + 1
	}
	return at + len(ws.we.OrderBy) + i
}

// drainLead passes the queued rows on, those whose LEAD row is past the
// partition's end with their defaults.
func (ws *windowStream) drainLead(out func([]interface{}) (bool, error)) (bool, error) {
	q := ws.leadQ
	ws.leadQ = nil
	for _, a := range ws.aggs {
		if !a.slide || a.delay == 0 {
			continue
		}
		// The rows whose frame end is past the partition's end.
		last := a.epos - 1
		for t := max(0, last-a.delay+1); t <= last; t++ {
			a.frameAt(t, last)
			q[len(q)-1-(last-t)][a.col] = a.value()
		}
		a.epos = 0
	}
	for i, row := range q {
		for _, sh := range ws.shifts {
			if sh.fn == "LEAD" && i+sh.n >= len(q) {
				row[sh.col] = row[sh.at+1]
			}
		}
		if stop, err := out(row); stop || err != nil {
			return stop, err
		}
	}
	return false, nil
}

// flush passes every row still held on: the peer group's, the
// partition's, then those waiting for LEAD values (the end of the rows).
func (ws *windowStream) flush(out func([]interface{}) (bool, error)) (bool, error) {
	if stop, err := ws.flushGroup(out); stop || err != nil {
		return stop, err
	}
	ws.partitionEnded() // the last partition ends with the rows
	if stop, err := ws.flushPart(out); stop || err != nil {
		return stop, err
	}
	return ws.drainLead(out)
}

// flushGroup passes the held peer group's rows on with the aggregates'
// values and, for CUME_DIST, the partition's rows through the group.
func (ws *windowStream) flushGroup(out func([]interface{}) (bool, error)) (bool, error) {
	if !ws.peerHold {
		return false, nil
	}
	vals := make([]interface{}, len(ws.aggs))
	for i, a := range ws.aggs {
		vals[i] = a.value()
	}
	through := ws.n // the group is the partition's last rows so far
	return ws.group.take(func(row []interface{}) (bool, error) {
		for i, a := range ws.aggs {
			if !a.running && !a.whole && !a.suffix {
				row[a.col] = vals[i]
			}
		}
		for _, pt := range ws.parts {
			if pt.fn == "CUME_DIST" {
				row[pt.col] = through
			}
		}
		return ws.toPart(row, out)
	})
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
