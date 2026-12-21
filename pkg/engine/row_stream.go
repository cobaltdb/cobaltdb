package engine

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed results. Query returned a SELECT's rows all at once, so a
// server sending a large table to a client (mysqldump, an export) held it
// in memory first: SELECT * of a 1M row table peaked at 881 MB. A caller
// that sends rows as they come (the MySQL protocol) passes a RowStreamer
// with WithRowStreamer. A top-level single-table SELECT the catalog can
// stream (catalog_row_stream.go) then runs in two steps:
//
//   - a probe: the usual read, whose rows a sink collects; a result of up
//     to streamFirstRows rows is returned as before, unchanged;
//   - past that many rows the probe stops, and the statement runs again
//     on a read snapshot of its tables (or the transaction's snapshot),
//     since rows already sent cannot be read again: the first
//     streamFirstRows rows give the result's metadata (StartRows) and
//     every row goes to the streamer as it is read (SendRow). Query then
//     returns a Rows with no rows whose Streamed reports it.
//
// Rows are sent while the statement runs, so its session state (clock,
// collation, warnings) applies to every row.

// RowStreamer takes a large result's rows as they are read.
type RowStreamer interface {
	// StartRows is called once, before any row is sent, with a Rows
	// holding the result's first rows (for its column metadata; they are
	// sent again through SendRow).
	StartRows(first *Rows) error
	// SendRow sends one row; it is valid only during the call.
	SendRow(row []interface{}) error
}

// ErrStreamDeclined is returned by StartRows, before it sends anything, for
// a result the streamer cannot send while it is read (binary rows whose
// column types the first rows do not settle): the statement's rows are
// then collected and Query returns them as usual.
var ErrStreamDeclined = errors.New("streamed result declined")

type rowStreamerKey struct{}

type rowStreamerSlot struct {
	streamer RowStreamer
	claimed  bool
}

// WithRowStreamer makes Query send a large SELECT result to s.
func WithRowStreamer(ctx context.Context, s RowStreamer) context.Context {
	return context.WithValue(ctx, rowStreamerKey{}, &rowStreamerSlot{streamer: s})
}

// streamFirstRows is the result size past which a SELECT streams.
const streamFirstRows = 4096

var errStreamLarge = errors.New("result past the streamed result threshold")

// claimRowStreamer returns the streamer for the statement Query runs, once:
// statements it runs inside (and a count SQL_CALC_FOUND_ROWS reruns) get
// none.
func (db *DB) claimRowStreamer(ctx context.Context, stmt *query.SelectStmt) RowStreamer {
	if ctx == nil {
		return nil
	}
	slot, _ := ctx.Value(rowStreamerKey{}).(*rowStreamerSlot)
	if slot == nil || slot.claimed {
		return nil
	}
	slot.claimed = true
	if stmt.CalcFoundRows || isForUpdateStatement(stmt) {
		return nil
	}
	if sess := sessionFrom(ctx); sess != nil {
		if _, limited := sess.sqlSelectLimit(); limited && !statementHasLimit(stmt) {
			return nil // sql_select_limit cuts the materialized rows
		}
	}
	return slot.streamer
}

// streamSink is the catalog sink of a streamable SELECT: it keeps the
// first streamFirstRows rows and then stops the read (a probe, no
// streamer) or streams.
type streamSink struct {
	db       *DB
	stmt     *query.SelectStmt
	args     []interface{}
	streamer RowStreamer
	called   bool
	columns  []string
	first    [][]interface{}
	started  bool
	declined bool
	sent     int64
	// keep: a top-level statement's probe, which takes a whole result the
	// catalog spooled (a grouped statement's) as kept, sent by sendKept
	// instead of a second read; other probes (a UNION's branches) get the
	// rows returned.
	keep bool
	kept *catalog.KeptRows
}

func (s *streamSink) reset() {
	s.called, s.columns, s.first = false, nil, nil
	s.dropKept()
}

func (s *streamSink) dropKept() {
	if s.kept != nil {
		s.kept.Close()
		s.kept = nil
	}
}

func (s *streamSink) take(columns []string, rows [][]interface{}) error {
	s.called, s.columns = true, columns
	for _, row := range rows {
		if s.started {
			if err := s.streamer.SendRow(row); err != nil {
				return err
			}
			s.sent++
			continue
		}
		if len(s.first) < streamFirstRows || s.declined {
			// Streamed rows are made for the sink (a scan's own slice;
			// values view the scan's blocks, which they keep alive).
			s.first = append(s.first, row)
			continue
		}
		if s.streamer == nil {
			return errStreamLarge
		}
		if err := s.streamer.StartRows(s.db.selectResult(s.stmt, s.columns, s.first, s.args)); err != nil {
			if errors.Is(err, ErrStreamDeclined) {
				s.declined = true
				s.first = append(s.first, row)
				continue
			}
			return err
		}
		s.started = true
		for _, r := range s.first {
			if err := s.streamer.SendRow(r); err != nil {
				return err
			}
			s.sent++
		}
		s.first = nil
		if err := s.streamer.SendRow(row); err != nil {
			return err
		}
		s.sent++
	}
	return nil
}

// read runs the statement once with the sink bound.
func (s *streamSink) read(ctx context.Context) (*Rows, error) {
	switch {
	case s.streamer == nil && s.keep:
		// A probe: a sorted scan past streamFirstRows rows stops at once,
		// and a grouped result made whole is kept (sendKept).
		defer catalog.BindRowSinkProbeKeeping(s.stmt, s.take, streamFirstRows, errStreamLarge, func(k *catalog.KeptRows) {
			s.dropKept()
			s.kept = k
		})()
	case s.streamer == nil:
		defer catalog.BindRowSinkProbe(s.stmt, s.take, streamFirstRows, errStreamLarge)()
	default:
		defer catalog.BindClientRowSink(s.stmt, s.take)()
	}
	rows, err := s.db.executeSelectOnce(ctx, s.stmt, s.args)
	switch {
	case err != nil:
		s.dropKept()
		return nil, err
	case s.started:
		return &Rows{columns: s.columns, streamed: true, count: s.sent}, nil
	case s.called:
		return s.db.selectResult(s.stmt, s.columns, s.first, s.args), nil
	}
	return rows, nil // the catalog did not stream this statement
}

// executeSelectStreamed is executeSelect for a statement whose result may
// go to a streamer.
func (db *DB) executeSelectStreamed(ctx context.Context, stmt *query.SelectStmt, args []interface{}, streamer RowStreamer) (rows *Rows, err error) {
	if stmt, err = db.resolveSelectDefaults(stmt); err != nil {
		return nil, err
	}
	if !joinExport(stmt) && !groupExport(stmt) {
		probe := &streamSink{db: db, stmt: stmt, args: args, keep: true}
		err = db.consistentRead(ctx, stmt, func(ctx context.Context) error {
			probe.reset()
			var e error
			rows, e = probe.read(ctx)
			return e
		})
		if err == nil && probe.kept != nil {
			return probe.sendKept(rows, streamer)
		}
		probe.dropKept()
		if !errors.Is(err, errStreamLarge) {
			return rows, err
		}
	}
	// Large: read once more from a snapshot, sending rows as they come.
	// (A result of up to streamFirstRows rows read this way is returned
	// whole, streamSink.read.)
	stream := &streamSink{db: db, stmt: stmt, args: args, streamer: streamer}
	plain := ctx
	ctx = context.WithValue(ctx, consistentReadKey{}, true)
	if snap, err := db.transactionReadSnapshot(plain, stmt); err != nil {
		return nil, err
	} else if snap != nil {
		defer snap.Bind()()
		return stream.read(ctx)
	}
	snap, ok := db.catalog.BeginReadSnapshot(db.catalog.ReadTables(stmt))
	if !ok { // no snapshot (trees with a memory limit): the rows are held
		err = db.consistentRead(plain, stmt, func(ctx context.Context) error {
			var e error
			rows, e = db.executeSelectOnce(ctx, stmt, args)
			return e
		})
		return rows, err
	}
	defer snap.Release()
	defer snap.Bind()()
	return stream.read(ctx)
}

// keptProbeResults counts results sent from a probe's kept rows (tests).
var keptProbeResults atomic.Int64

// sendKept sends the result a probe kept (a grouped statement's, made
// whole by the probe, which consistentRead accepted) to streamer, as a
// streamed read would: past streamFirstRows rows streamed, else returned.
// rows is the probe's result, without the kept rows.
func (s *streamSink) sendKept(rows *Rows, streamer RowStreamer) (*Rows, error) {
	keptProbeResults.Add(1)
	kept := s.kept
	s.kept = nil
	defer kept.Close()
	stream := &streamSink{db: s.db, stmt: s.stmt, args: s.args, streamer: streamer}
	if err := kept.Replay(stream.take); err != nil {
		return nil, err
	}
	switch {
	case stream.started:
		return &Rows{columns: stream.columns, streamed: true, count: stream.sent}, nil
	case stream.called:
		return s.db.selectResult(s.stmt, stream.columns, stream.first, s.args), nil
	}
	return rows, nil // no rows
}

// joinExport reports a join without WHERE or LIMIT, whose result is
// likely large: it skips the probe and reads once, on a snapshot. Its
// probe joined everything a first time (a hash join reads and hashes its
// joined tables whole before the first row) only to stop after
// streamFirstRows rows.
func joinExport(stmt *query.SelectStmt) bool {
	return len(stmt.Joins) > 0 && stmt.Where == nil && stmt.Limit == nil
}

// groupExport reports a GROUP BY without WHERE whose groups the catalog
// passes to the client as they are made (no ORDER BY, DISTINCT, LIMIT or
// OFFSET; catalog_group_emit.go): it reads once, on a snapshot, as a
// joinExport does. With a WHERE the probe runs and keeps the grouped rows
// in a spool (sendKept), so its result is never grouped a second time; a
// snapshot read is not disturbed by commits during a long grouping.
func groupExport(stmt *query.SelectStmt) bool {
	return len(stmt.GroupBy) > 0 && stmt.Where == nil && len(stmt.OrderBy) == 0 &&
		!stmt.Distinct && stmt.Limit == nil && stmt.Offset == nil && !stmt.Rollup
}
