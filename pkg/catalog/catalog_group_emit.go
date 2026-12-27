package catalog

import (
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Grouped rows to a nested sink. A derived table that groups (SELECT
// COUNT(*) FROM (SELECT k, COUNT(*) ... GROUP BY k) d, the pagination
// count ORMs send for grouped queries) returned all its result rows at
// once, and the outer query held them (632K groups of a 1M row table:
// 328 MB). When the outer query reads the derived rows a batch at a time
// (catalog_derived_stream.go binds a sink for the derived statement) and
// nothing processes the grouped rows afterwards (no ORDER BY, DISTINCT,
// LIMIT/OFFSET, windows or hidden columns), streamed groups pass their
// result rows to the sink as they are made (emitGroupRows): held groups
// in their order, each state dropped with its row; groups that went to
// runs (catalog_group_spill.go) come out of the merge in key order and are
// put back in the groups' order (first appearance, or the key values for
// groupsSortedByKey) by an external sort (placementSort, the sort of
// catalog_order_spill.go over the row plus its placement keys).

//
// A top-level statement's client sink (the engine streaming a result to a
// MySQL client, catalog_row_stream.go) takes them too: SELECT k,
// GROUP_CONCAT(DISTINCT c) FROM t GROUP BY k over 1M rows held its 632K
// result rows (534 MB peak) before the first was sent. Grouping runs under
// the catalog's read lock and a client may be slow, so those rows go to a
// rowSpool, passed to the client by Select once the lock is released
// (replayRowSpool), as a join's are (catalog_join_stream.go). A probe read
// that keeps such results (BindRowSinkProbeKeeping) gets the spool itself
// (KeptRows): grouping makes every row before the first, so the engine
// sends the probe's result from the spool rather than reading the
// statement again (SELECT k, COUNT(*) FROM t WHERE id > 0 GROUP BY k over
// 1M rows held its 632K rows, 271 MB peak). Another probe gets the rows
// returned. The engine reads a grouped statement without WHERE once, on
// a snapshot (groupExport).

var groupResultStreamOff atomic.Bool

// SetGroupResultStreaming turns streamed grouped rows for a top-level
// statement's client sink on (the default) or off, for tests comparing
// them with returned rows; it returns a function restoring the previous
// setting.
func SetGroupResultStreaming(on bool) func() {
	prev := !groupResultStreamOff.Swap(!on)
	return func() { groupResultStreamOff.Store(!prev) }
}

// groupEmitTarget returns the sink a grouped statement's result rows go
// to as they are made, when its bound sink b takes them: a nested
// statement's sink the catalog bound (directly), or a top-level
// statement's client sink (through a spool, set on b by keepGroupSpool).
// nil: the rows are returned. The caller has checked that nothing
// processes the rows afterwards.
func (c *Catalog) groupEmitTarget(b *rowSinkBinding, nested bool) (RowSink, *rowSpool, error) {
	switch {
	case b == nil:
		return nil, nil, nil
	case b.probeRows > 0:
		if nested || b.keep == nil || groupResultStreamOff.Load() {
			return nil, nil, nil
		}
		if spool := c.newResultSpool(nil); spool != nil {
			return spool.add, spool, nil
		}
		return nil, nil, nil
	case nested && !b.client:
		return b.sink, nil, nil
	case nested || !b.client || groupResultStreamOff.Load():
		return nil, nil, nil
	}
	sink, spool, ok, err := c.sinkTarget(b, false, nil)
	if !ok || err != nil {
		return nil, nil, err
	}
	return sink, spool, nil
}

// keepGroupSpool hands a spool groupEmitTarget made to b for Select to
// replay, or drops it when the statement failed.
func keepGroupSpool(b *rowSinkBinding, spool *rowSpool, err error) {
	if spool == nil {
		return
	}
	if err != nil {
		spool.close()
		return
	}
	b.spool = spool
}

// KeptRows is a probe read's result held in a spool (its first rows in
// memory, the rest in a scratch file), from BindRowSinkProbeKeeping.
type KeptRows struct {
	spool *rowSpool
}

// Replay passes the rows to sink a batch at a time; rows are valid only
// during the call.
func (k *KeptRows) Replay(sink RowSink) error {
	return k.spool.replay(sink)
}

// Close drops the rows and their scratch file.
func (k *KeptRows) Close() {
	k.spool.close()
}

// groupRowEmitter passes a grouped statement's result rows to a sink a
// batch at a time.
type groupRowEmitter struct {
	sink  RowSink
	cols  []string
	batch [][]interface{}
}

func (e *groupRowEmitter) add(row []interface{}) error {
	e.batch = append(e.batch, row)
	if len(e.batch) >= rowStreamBatch {
		return e.flush()
	}
	return nil
}

func (e *groupRowEmitter) flush() error {
	if len(e.batch) == 0 {
		return nil
	}
	err := e.sink(e.cols, e.batch)
	clear(e.batch)
	e.batch = e.batch[:0]
	return err
}

// groupRowEmitterFor returns the emitter of a grouped statement's rows
// to emit, or nil when they are returned: groups that were not streamed,
// or spilled groups sorted by key values an expression gives (its error
// puts them in first-appearance order, known only once every group is
// placed).
func (c *Catalog) groupRowEmitterFor(emit RowSink, states map[string]*groupState, folder *groupFolder, table *TableDef, stmt *query.SelectStmt, specs []groupBySpec, cols []string) *groupRowEmitter {
	if emit == nil || states == nil {
		return nil
	}
	if folder.spilled() && c.groupsSortedByKey(table, stmt, specs, 2) {
		for _, s := range specs {
			if s.index < 0 {
				return nil
			}
		}
	}
	return &groupRowEmitter{sink: emit, cols: cols}
}

// emitGroupRows passes the empty-input row, if any, and the groups'
// result rows to em; it returns no rows.
func (c *Catalog) emitGroupRows(em *groupRowEmitter, empty [][]interface{}, folder *groupFolder, states map[string]*groupState, order []string, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef, args []interface{}, specs []groupBySpec) ([]string, [][]interface{}, error) {
	for _, r := range empty {
		if err := em.add(r); err != nil {
			return nil, nil, err
		}
	}
	var err error
	if folder.spilled() {
		_, err = c.spilledGroupResultRows(folder, states, stmt, selectCols, table, args, specs, em)
	} else {
		_, err = c.groupStateResultRows(folder, states, order, stmt, selectCols, table, args, em)
	}
	if err == nil {
		err = em.flush()
	}
	if err != nil {
		return nil, nil, err
	}
	return em.cols, nil, nil
}

// placementSort sorts spilled groups' result rows of width columns, each
// followed by its placement keys (the group key values when byKey, then
// the group's first-appearance number), as spilledGroupResultRows places
// held rows.
func (c *Catalog) placementSort(width int, specs []groupBySpec, byKey bool) *sortedScan {
	n := 1
	if byKey {
		n += len(specs)
	}
	o := &rowOrder{
		orderBy:   make([]*query.OrderByExpr, n),
		colIdxs:   make([]int, n),
		folds:     make([]foldKind, n),
		enums:     make([][]string, n),
		jsonKinds: make([]int, n),
	}
	for i := range o.orderBy {
		o.orderBy[i] = &query.OrderByExpr{Desc: byKey && i < len(specs) && specs[i].desc}
		o.colIdxs[i] = width + i
	}
	s := &sortedScan{order: o, nkeys: n, visible: width}
	c.setSortScratch(s)
	return s
}
