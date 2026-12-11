package catalog

import "sync/atomic"

// Single-table statements with subqueries stream through a spool. A
// statement with a subquery scans holding the catalog lock (the subquery
// runs selectLocked again, and the lock is not reentrant), and a client
// sink may wait for its client, so such a statement used to hold its
// whole result: SELECT id FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE
// t2.id = t.k) over 1M rows peaked at 282 MB. A top-level statement's
// client sink now takes the rows through a scratch-file rowSpool, which
// Select replays once the lock is released (replayRowSpool), as a join's
// rows are (catalog_join_stream.go); a probe's sink and a nested
// statement's take them directly, as before.

var subqueryStreamOff atomic.Bool

// SetSubqueryStreaming turns streaming of single-table statements with
// subqueries through a spool on or off (tests compare it with the held
// result). It returns the function that restores the previous setting.
func SetSubqueryStreaming(on bool) func() {
	prev := !subqueryStreamOff.Swap(!on)
	return func() { subqueryStreamOff.Store(!prev) }
}

// lockedScanSink returns the sink a top-level single-table statement
// that scans holding the catalog lock passes its rows to: the bound sink
// itself for a probe, or a spool for a client sink. ok is false when the
// rows are held as before.
func (cat *Catalog) lockedScanSink(b *rowSinkBinding, cols []string) (RowSink, *rowSpool, bool, error) {
	if b == nil || subqueryStreamOff.Load() {
		return nil, nil, false, nil
	}
	return cat.sinkTarget(b, false, cols)
}
