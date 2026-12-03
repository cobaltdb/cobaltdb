package catalog

import (
	"bufio"
	"errors"
	"io"
	"os"
	"strconv"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Spilled joined tables. A joined base table no index serves is read
// whole and kept for every batch of main rows (joinRightCache): an
// unindexed join of a 10M-row table held all of it (441 MB with only the
// columns the statement reads). Past joinSpillBytes the rows go to a
// scratch file instead (joinHold, a rowSpool), and each join pass reads
// the file back a part of half the budget (at least joinSpillMinPart
// rows) at a time (executeSpilledJoinPass): every part is joined to the left rows as an
// INNER join, recording each joined row's left row
// (executeJoinPassTracked), and the parts' results are merged left row by
// left row, each row's matches in the table's order, with a LEFT join's
// unmatched rows padded with NULLs. The rows come out as a pass over the
// whole table gives them. Once a joined table is spilled, the main table's
// rows, only the columns the statement reads (joinReadColumns), are joined
// in blocks that hold about the budget with the rows they join to, and at
// least a part of an unspilled join (eachJoinedBatch), so the file is
// read once per block. Two tables both past the budget make several
// passes over the file: 1M x 1M rows took 8.3 s instead of 5.9 s, at 367
// MB instead of 438 MB.
//
// RIGHT and FULL joins (which need the unmatched right rows of every left
// row), joined derived tables, CTEs and views (already held whole) and
// databases without scratch files keep the table in memory.

// joinSpillBytes is what a joined table read whole may hold in memory
// before going to a scratch file (0: never).
var joinSpillBytes atomic.Int64

func init() {
	joinSpillBytes.Store(64 << 20)
	if v := os.Getenv("COBALTDB_JOIN_SPILL_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			joinSpillBytes.Store(n)
		}
	}
}

// SetJoinSpillBytes sets joinSpillBytes (0 turns spilling off) and returns
// a function restoring it (tests).
func SetJoinSpillBytes(n int64) func() {
	old := joinSpillBytes.Swap(n)
	return func() { joinSpillBytes.Store(old) }
}

// joinSpills counts the joined tables written to scratch files.
var joinSpills atomic.Int64

// JoinSpillCount is the number of joined tables written to scratch files.
func JoinSpillCount() int64 { return joinSpills.Load() }

// joinSpillPart is how many bytes of the joined table's rows a spilled
// join holds at once.
func joinSpillPart() int64 {
	if n := joinSpillBytes.Load() / 2; n > 0 {
		return n
	}
	return 1
}

// joinSpillBlock is how many bytes of main rows a join over a spilled
// table joins at once (eachJoinedBatch).
func joinSpillBlock() int64 {
	if n := joinSpillBytes.Load(); n > 0 {
		return n
	}
	return 1
}

// joinSpillable reports whether a joined table read whole may go to a
// scratch file.
func (c *Catalog) joinSpillable(join *query.JoinClause, cache *joinRightCache) bool {
	if cache == nil || joinSpillBytes.Load() <= 0 || c.joinBaseTable(join.Table) == nil {
		return false
	}
	switch join.Type {
	case query.TokenRight, query.TokenFull, query.TokenOuter:
		return false
	}
	return true
}

// joinHold collects a joined table's rows: in memory up to
// joinSpillBytes, then in a scratch file.
type joinHold struct {
	c     *Catalog
	rows  [][]interface{}
	bytes int64
	spool *rowSpool
	off   bool // no scratch files: everything stays in memory
	one   [][]interface{}
}

func (h *joinHold) add(row []interface{}) error {
	if h.spool != nil {
		h.one = append(h.one[:0], row)
		return h.spool.add(nil, h.one)
	}
	h.rows = append(h.rows, row)
	if h.off {
		return nil
	}
	h.bytes += heldRowBytes(row)
	if h.bytes <= joinSpillBytes.Load() {
		return nil
	}
	spool, ok, err := h.c.newRowSpool(nil, "j")
	if err != nil {
		return err
	}
	if !ok {
		h.off = true
		return nil
	}
	joinSpills.Add(1)
	h.spool = spool
	err = spool.add(nil, h.rows)
	h.rows, h.bytes = nil, 0
	return err
}

// close drops the hold's scratch file.
func (h *joinHold) close() {
	if h != nil && h.spool != nil {
		h.spool.close()
		h.spool = nil
	}
}

// joinSpillMinPart is the fewest rows a part of a spilled table holds
// (bar the last): each part is a join pass over every left row of the
// block, so one-row parts made a join quadratic.
const joinSpillMinPart = 4096

// eachPart passes the spooled rows to fn in order, in parts of about
// maxBytes and at least joinSpillMinPart rows; the spool is left as it
// was, so it can be read again.
func (s *rowSpool) eachPart(maxBytes int64, fn func([][]interface{}) error) error {
	if err := s.w.Flush(); err != nil {
		return err
	}
	var part [][]interface{}
	var n int64
	take := func(row []interface{}) error {
		part = append(part, row)
		n += heldRowBytes(row)
		if n < maxBytes || len(part) < joinSpillMinPart {
			return nil
		}
		p := part
		part, n = nil, 0
		return fn(p)
	}
	r := bufio.NewReaderSize(io.NewSectionReader(s.file, 0, s.size), 64<<10)
	for {
		row, err := readSortRow(r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if err := take(row); err != nil {
			return err
		}
	}
	for _, row := range s.mem {
		if err := take(row); err != nil {
			return err
		}
	}
	if len(part) > 0 {
		return fn(part)
	}
	return nil
}

// executeSpilledJoinPass is executeJoinPass over a joined table held in
// spool (INNER, LEFT or CROSS joins): each part of the table is joined to
// the left rows on its own, and the results are merged in left row order.
func (c *Catalog) executeSpilledJoinPass(left [][]interface{}, spool *rowSpool, joinTableCols, combinedColumns, newCombinedColumns []ColumnDef, cond query.Expression, args []interface{}, isLeftJoin, isCrossJoin bool, joinAlias string) ([][]interface{}, error) {
	if len(left) == 0 {
		return nil, nil
	}
	cc := c.newCancelCheck()
	var outs [][][]interface{}
	var lefts [][]int
	err := spool.eachPart(joinSpillPart(), func(part [][]interface{}) error {
		var leftOf []int
		out, err := c.executeJoinPassTracked(left, part, nil, joinTableCols, combinedColumns, newCombinedColumns, cond, args, false, false, isCrossJoin, joinAlias, &leftOf)
		if err != nil {
			return err
		}
		if err := cc.err(); err != nil {
			return err // a canceled pass returns no rows
		}
		if len(out) > 0 {
			outs, lefts = append(outs, out), append(lefts, leftOf)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	total := 0
	for _, out := range outs {
		total += len(out)
	}
	if isLeftJoin {
		total += len(left)
	}
	result := make([][]interface{}, 0, min(total, 1<<20))
	pos := make([]int, len(outs))
	for li, leftRow := range left {
		matched := false
		for k, out := range outs {
			for pos[k] < len(out) && lefts[k][pos[k]] == li {
				if err := cc.addRow(); err != nil {
					return nil, err
				}
				result = append(result, out[pos[k]])
				out[pos[k]] = nil
				pos[k]++
				matched = true
			}
		}
		if isLeftJoin && !matched {
			if err := cc.addRow(); err != nil {
				return nil, err
			}
			combined := make([]interface{}, len(leftRow)+len(joinTableCols))
			copy(combined, leftRow)
			result = append(result, combined)
		}
	}
	return result, nil
}
