package catalog

import (
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed results. A SELECT returned every result row at once, so a
// server sending a large table to a client (mysqldump, an export) held
// all of it in memory first: SELECT * of a 1M row table peaked at 881 MB.
// A caller that can send rows as they are read (the engine, for the MySQL
// protocol) binds a RowSink for its statement: a single-table SELECT whose
// rows need no further processing but OFFSET and LIMIT (no ORDER BY,
// DISTINCT, grouping, windows, subqueries or RLS) then passes its rows to
// the sink a batch at a time while it scans and returns none. Only the
// statement the sink was bound for streams; the catalog binds sinks for
// nested statements it can read a batch at a time itself (a derived
// UNION's right side, catalog_union_stream.go; a derived table under an
// outer query that reads row by row, catalog_derived_stream.go).

// RowSink receives a SELECT's result rows a batch at a time, with the
// result's column names. The rows and their values are valid only during
// the call.
type RowSink func(columns []string, rows [][]interface{}) error

type rowSinkBinding struct {
	stmt *query.SelectStmt
	sink RowSink
	// probeRows > 0: a probe read, which a sorted scan (sortedScan) stops
	// with probeFull once it holds more rows than that.
	probeRows int
	probeFull error
	// client: the sink sends rows to a client and may wait for it, so it
	// is never called with the catalog lock held (BindClientRowSink).
	client bool
	// spool: a join's rows, passed to sink once the lock is released
	// (catalog_join_stream.go).
	spool *rowSpool
	// keep: a probe taking a grouped statement's whole result as a spool
	// instead of its rows (BindRowSinkProbeKeeping).
	keep func(*KeptRows)
}

var rowSinks sync.Map // goroutine id -> *rowSinkBinding

// BindRowSink makes the calling goroutine's Select of stmt pass its rows
// to sink as it reads them when the statement's shape allows, returning no
// rows itself. It returns the function that unbinds the sink.
func BindRowSink(stmt *query.SelectStmt, sink RowSink) func() {
	return bindRowSink(&rowSinkBinding{stmt: stmt, sink: sink})
}

// BindClientRowSink is BindRowSink for a sink that sends the rows to a
// client: a join statement's rows go to it through a scratch file once
// the catalog lock is released (catalog_join_stream.go).
func BindClientRowSink(stmt *query.SelectStmt, sink RowSink) func() {
	return bindRowSink(&rowSinkBinding{stmt: stmt, sink: sink, client: true})
}

// BindRowSinkProbe is BindRowSink for a read that only wants results of
// up to rows rows: a sorted scan holding more stops with full instead of
// sorting them all (a larger result is read again, streamed).
func BindRowSinkProbe(stmt *query.SelectStmt, sink RowSink, rows int, full error) func() {
	return bindRowSink(&rowSinkBinding{stmt: stmt, sink: sink, probeRows: rows, probeFull: full})
}

// BindRowSinkProbeKeeping is BindRowSinkProbe for a caller that takes a
// result the catalog makes whole before its first row (a grouped
// statement's, catalog_group_emit.go) as a spool: Select passes it to
// keep instead of returning the rows, and the caller sends or drops it.
func BindRowSinkProbeKeeping(stmt *query.SelectStmt, sink RowSink, rows int, full error, keep func(*KeptRows)) func() {
	return bindRowSink(&rowSinkBinding{stmt: stmt, sink: sink, probeRows: rows, probeFull: full, keep: keep})
}

// bindRowSink binds b to the calling goroutine; the function it returns
// puts back the binding it replaced (a nested statement's sink, bound
// while the outer statement runs, must not unbind the outer one: Select
// replays the outer binding's spool after the statement).
func bindRowSink(b *rowSinkBinding) func() {
	gid := goroutineID()
	prev, had := rowSinks.Load(gid)
	rowSinks.Store(gid, b)
	return func() {
		if had {
			rowSinks.Store(gid, prev)
		} else {
			rowSinks.Delete(gid)
		}
	}
}

// rowStreamBatch is how many rows a streamed scan passes per sink call.
const rowStreamBatch = 1024

// boundRowSink returns the sink bound for stmt on this goroutine, or nil.
// Cached results need the rows, so a catalog with a query cache streams
// nothing.
func (cat *Catalog) boundRowSink(stmt *query.SelectStmt) *rowSinkBinding {
	v, ok := rowSinks.Load(goroutineID())
	if !ok {
		return nil
	}
	b := v.(*rowSinkBinding)
	if b.stmt != stmt || cat.queryCache.Load() != nil {
		return nil
	}
	return b
}

// rowStream passes a scan's result rows to a sink in batches, applying
// OFFSET and LIMIT as applySelectPostProcess does.
type rowStream struct {
	sink    RowSink
	columns []string
	skip    int // OFFSET rows still to skip
	left    int // LIMIT rows still to pass, -1 for no LIMIT
	batch   [][]interface{}
}

func (cat *Catalog) newRowStream(sink RowSink, columns []string, stmt *query.SelectStmt, args []interface{}) *rowStream {
	rs := &rowStream{sink: sink, columns: columns, left: -1}
	if stmt.Offset != nil {
		if v, err := evaluateExpression(cat, nil, nil, stmt.Offset, args); err == nil {
			if n, ok := toInt(v); ok && n > 0 {
				rs.skip = int(n)
			}
		}
	}
	if stmt.Limit != nil {
		if v, err := evaluateExpression(cat, nil, nil, stmt.Limit, args); err == nil {
			if n, ok := toInt(v); ok && n >= 0 {
				rs.left = int(n)
			}
		}
	}
	return rs
}

// add takes the next result row; it reports true when the scan can stop
// (LIMIT reached, or the sink failed).
func (rs *rowStream) add(row []interface{}) (bool, error) {
	if rs.skip > 0 {
		rs.skip--
		return false, nil
	}
	if rs.left == 0 {
		return true, nil
	}
	rs.batch = append(rs.batch, row)
	if rs.left > 0 {
		rs.left--
	}
	if len(rs.batch) >= rowStreamBatch {
		if err := rs.flush(); err != nil {
			return true, err
		}
	}
	return rs.left == 0, nil
}

// flush passes the rows batched so far.
func (rs *rowStream) flush() error {
	if len(rs.batch) == 0 {
		return nil
	}
	err := rs.sink(rs.columns, rs.batch)
	rs.batch = rs.batch[:0]
	return err
}
