package catalog

import (
	"errors"
	"math"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A join held its main table's rows (and every joined row) before the
// WHERE ran: an unindexed join of a 1M row main table held all of it even
// when a few rows joined. joinedRows reads a plain main table a batch of
// joinBatchRows rows at a time and runs each batch through the joins and
// the WHERE, keeping only the joined rows that pass. Every join pass
// emits rows left row by left row, so the batches' results in turn are
// the rows of one pass, in the same order. A joined table read whole
// (no index serves the ON) is read once and kept for every batch
// (joinRightCache); an index lookup runs per batch, which also lets the
// index serve main tables past maxIndexedJoinLeftRows. RIGHT and FULL
// joins (which need every left row before their unmatched right rows),
// AS OF and main tables read through an index or not plain (derived, CTE,
// view, partitioned, foreign) keep the single pass. Without ORDER BY,
// DISTINCT, windows and grouping, the read stops once LIMIT + OFFSET rows
// joined (joinRowsWanted).

const joinBatchRows = 4096

// joinBatchingOff turns batching off (tests compare both paths).
var joinBatchingOff bool

// SetJoinBatching turns batched join reads on or off and returns a
// function restoring the previous setting (tests).
func SetJoinBatching(on bool) func() {
	old := joinBatchingOff
	joinBatchingOff = !on
	return func() { joinBatchingOff = old }
}

// joinRightCache keeps the joined tables read whole, by join position.
type joinRightCache struct {
	m map[int]*joinRight
	// stmt is the statement joining, whose reads decide the columns kept
	// of a joined base table (joinReadColumns); nil keeps them all.
	stmt *query.SelectStmt
}

type joinRight struct {
	cols []ColumnDef
	rows [][]interface{}
	memo joinHashMemo
	// hold is set when the rows went to a scratch file (rows is then
	// nil; catalog_join_spill.go).
	hold *joinHold
}

// spoolAt returns the scratch file holding the rows of join i, or nil
// when they are in memory or not read whole.
func (jc *joinRightCache) spoolAt(i int) *rowSpool {
	if r, ok := jc.get(i); ok && r.hold != nil {
		return r.hold.spool
	}
	return nil
}

// spilled reports whether a joined table went to a scratch file.
func (jc *joinRightCache) spilled() bool {
	if jc == nil {
		return false
	}
	for _, r := range jc.m {
		if r.hold != nil && r.hold.spool != nil {
			return true
		}
	}
	return false
}

// close drops the scratch files of spilled tables.
func (jc *joinRightCache) close() {
	if jc == nil {
		return
	}
	for _, r := range jc.m {
		r.hold.close()
	}
}

func (jc *joinRightCache) get(i int) (*joinRight, bool) {
	if jc == nil {
		return nil, false
	}
	r, ok := jc.m[i]
	return r, ok
}

func (jc *joinRightCache) put(i int, cols []ColumnDef, rows [][]interface{}) *joinRight {
	r := &joinRight{cols: cols, rows: rows}
	if jc == nil {
		return r
	}
	if jc.m == nil {
		jc.m = map[int]*joinRight{}
	}
	jc.m[i] = r
	return r
}

// joinHashMemo keeps what executeJoinPass derives from a joined table's
// rows alone, for the next batch of left rows over the same rows: a 1M
// row table joined to a main table read in 245 batches built its hash
// table 245 times (26.8 s; 2.7 s in one pass). One entry each: a statement
// keeps one hashing choice per join.
type joinHashMemo struct {
	spec      joinHashSpec
	hash      *joinHashTable
	exprOf    query.Expression // rightVals are exprOf's values per row
	rightVals []interface{}
	distinct  map[int]int // column -> distinctColumnValues
}

// joinHashSpec is what a hash table of the joined rows depends on.
type joinHashSpec struct {
	col     int
	expr    query.Expression
	fold    foldKind
	numeric bool
}

// joinChainFunc joins main rows through a statement's joins.
type joinChainFunc func(mainCols []ColumnDef, rows [][]interface{}, cache *joinRightCache) ([][]interface{}, []ColumnDef, []tableOffset, error)

var errJoinRowsEnough = errors.New("join: enough rows")

// joinBatchable reports whether stmt's main table may be read in batches.
func (c *Catalog) joinBatchable(stmt *query.SelectStmt) bool {
	if joinBatchingOff || stmt.AsOf != nil || c.joinBaseTable(stmt.From) == nil {
		return false
	}
	for _, j := range stmt.Joins {
		if j == nil || j.Type == query.TokenRight || j.Type == query.TokenFull || j.Type == query.TokenOuter {
			return false
		}
	}
	return true
}

// joinRowsWanted is how many joined rows a non-grouped join statement
// returns at most (LIMIT + OFFSET), or -1 when every row is needed.
func (c *Catalog) joinRowsWanted(stmt *query.SelectStmt, selectCols []selectColInfo, args []interface{}) int {
	if stmt.Limit == nil || len(stmt.OrderBy) > 0 || stmt.Distinct {
		return -1
	}
	for _, ci := range selectCols {
		if ci.isWindow || len(ci.embeddedWindows) > 0 || ci.isAggregate || ci.hasEmbeddedAgg {
			return -1
		}
	}
	limitVal, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
	if err != nil {
		return -1
	}
	limit, ok := toInt(limitVal)
	if !ok || limit < 0 {
		return -1
	}
	offset := 0
	if stmt.Offset != nil {
		v, err := evaluateExpression(c, nil, nil, stmt.Offset, args)
		if err != nil {
			return -1
		}
		if o, ok := toInt(v); ok && o > 0 {
			offset = o
		}
	}
	if limit+offset > 1<<30 {
		return -1
	}
	return int(limit + offset)
}

// joinedBatch is a batch of joined rows the WHERE holds for, with their
// columns and table offsets. batched: the main table is read in batches,
// so the rows' main-table values may be views of the scan's blocks
// (detach what is kept) and nothing counted them yet.
type joinedBatch struct {
	main    int // the main table's columns, first in each row
	cols    []ColumnDef
	offsets []tableOffset
	rows    [][]interface{}
	batched bool
}

// eachJoinedBatch passes the joined rows the WHERE holds for to sink, in
// order, a batch at a time (once, possibly with no rows, when the main
// table is not read in batches), and returns the main table's columns. A
// sink returning errJoinRowsEnough ends the read without an error.
func (c *Catalog) eachJoinedBatch(stmt *query.SelectStmt, pushed joinFilters, args []interface{}, chain joinChainFunc, sink func(joinedBatch) error) ([]ColumnDef, error) {
	cache := &joinRightCache{stmt: stmt}
	defer cache.close()
	mainCols, rows, indexed, err := c.joinMainRowsByIndex(stmt, args)
	if err != nil {
		return nil, err
	}
	if indexed || !c.joinBatchable(stmt) {
		if !indexed {
			mainCols, rows, err = c.loadMainTableRowsFiltered(stmt.From, c.buildFDWScanOptions(stmt, args), pushed.main, args)
		} else {
			rows, err = filterRowsBy(rows, c.tableRowFilter(mainCols, refAlias(stmt.From), pushed.main, args))
		}
		if err != nil {
			return nil, err
		}
		joined, cols, offsets, err := chain(mainCols, rows, cache)
		if err != nil {
			return nil, err
		}
		joined, err = c.filterJoinedRows(joined, cols, stmt.Where, args)
		if err != nil {
			return nil, err
		}
		if err := sink(joinedBatch{cols: cols, offsets: offsets, rows: joined, main: len(mainCols)}); err != nil && !errors.Is(err, errJoinRowsEnough) {
			return nil, err
		}
		return mainCols, nil
	}

	cc := c.newCancelCheck()
	ran := false
	mainCols = c.joinBaseTable(stmt.From).Columns
	var split joinSplit
	// outPerMain: bytes of joined rows per main row, measured once a
	// joined table is spilled, to size the blocks below.
	var outPerMain int64
	run := func(part [][]interface{}) error {
		joined, jcols, joffsets, err := chain(mainCols, part, cache)
		if err != nil {
			return err
		}
		if err := cc.err(); err != nil {
			return err
		}
		split.note(len(part), len(joined))
		if len(part) > 0 && cache.spilled() {
			var n int64
			for _, r := range joined {
				n += heldRowBytes(r)
			}
			outPerMain = n / int64(len(part))
		}
		ran = true
		joined, err = c.filterJoinedRows(joined, jcols, stmt.Where, args)
		if err != nil {
			return err
		}
		return sink(joinedBatch{cols: jcols, offsets: joffsets, rows: joined, batched: true, main: len(mainCols)})
	}
	// Once a joined table is spilled, main rows are joined in blocks
	// (each join pass reads the scratch file once per block) that, with
	// the rows they join to, hold about joinSpillBytes, and at least as
	// many rows as a part of an unspilled join; a block keeps only the
	// columns the statement reads.
	var block [][]interface{}
	var blockBytes int64
	var mainKeep []bool
	keepSet := false
	flush := func() error {
		if len(block) == 0 {
			return nil
		}
		b := block
		block, blockBytes = nil, 0
		return run(b)
	}
	_, err = c.scanMainTableRows(stmt.From, c.buildFDWScanOptions(stmt, args), pushed.main, args, joinBatchRows, func(batch [][]interface{}) error {
		for len(batch) > 0 {
			if cache.spilled() {
				if !keepSet {
					mainKeep, keepSet = joinReadColumns(stmt, refAlias(stmt.From), mainCols), true
				}
				for _, row := range batch {
					row = detachRow(row, mainKeep) // kept past the scan's batch
					block = append(block, row)
					blockBytes += heldRowBytes(row)
				}
				// At least the part an unspilled join takes at once
				// (joinSplit): one-row blocks read the file per row.
				if blockBytes+int64(len(block))*outPerMain >= joinSpillBlock() && len(block) >= split.next(math.MaxInt32) {
					return flush()
				}
				return nil
			}
			part := batch[:split.next(len(batch))]
			batch = batch[len(part):]
			if err := run(part); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil && !errors.Is(err, errJoinRowsEnough) {
		return nil, err
	}
	if !ran { // no main rows: the joins still give the columns
		joined, cols, offsets, err := chain(mainCols, nil, cache)
		if err != nil {
			return nil, err
		}
		if err := sink(joinedBatch{cols: cols, offsets: offsets, rows: joined, main: len(mainCols)}); err != nil && !errors.Is(err, errJoinRowsEnough) {
			return nil, err
		}
	}
	return mainCols, nil
}

// joinedRows returns the main table's columns and the joined rows the
// WHERE holds for, with their columns and table offsets; want >= 0 allows
// stopping after that many rows.
func (c *Catalog) joinedRows(stmt *query.SelectStmt, pushed joinFilters, args []interface{}, want int, chain joinChainFunc) ([]ColumnDef, [][]interface{}, []ColumnDef, []tableOffset, error) {
	cc := c.newCancelCheck() // kept rows of batches count against the intermediate-row limit
	var out [][]interface{}
	var cols []ColumnDef
	var offsets []tableOffset
	mainCols, err := c.eachJoinedBatch(stmt, pushed, args, chain, func(b joinedBatch) error {
		cols, offsets = b.cols, b.offsets
		if !b.batched {
			out = append(out, b.rows...)
			return nil
		}
		for _, r := range b.rows {
			if err := cc.addRow(); err != nil {
				return err
			}
			if pushed.main == nil {
				// The main table's values are views of the scan's 16 KiB
				// blocks (screened rows were copied, scanMainTableRows):
				// a kept row must not pin a block of rows that did not join.
				for i := 0; i < b.main && i < len(r); i++ {
					r[i] = detachValue(r[i])
				}
			}
			out = append(out, r)
			if want >= 0 && len(out) >= want {
				return errJoinRowsEnough
			}
		}
		return nil
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	return mainCols, out, cols, offsets, nil
}

// distinctValues is distinctColumnValues(rows, col), kept in m.
func (m *joinHashMemo) distinctValues(rows [][]interface{}, col int) int {
	if m == nil {
		return distinctColumnValues(rows, col)
	}
	if n, ok := m.distinct[col]; ok {
		return n
	}
	n := distinctColumnValues(rows, col)
	if m.distinct == nil {
		m.distinct = map[int]int{}
	}
	m.distinct[col] = n
	return n
}

// joinSplit sizes the parts of a batch of main rows joined at once by the
// rows joining gave per main row so far, so a part joins to about
// joinPartRows rows: a main row meeting 1,000 rows made a 4,096-row batch
// 4M joined rows (1.8 GB) before the WHERE and the sink saw any.
type joinSplit struct {
	in, out int
}

const (
	joinPartRows  = 65536
	joinProbeRows = 256 // the first part, before any rate is known
)

func (s *joinSplit) next(n int) int {
	want := joinProbeRows
	if s.in > 0 {
		rate := s.out / s.in
		if rate < 1 {
			rate = 1
		}
		want = joinPartRows / rate
	}
	if want < 1 {
		want = 1
	}
	if want > n {
		want = n
	}
	return want
}

func (s *joinSplit) note(in, out int) {
	s.in += in
	s.out += out
}
