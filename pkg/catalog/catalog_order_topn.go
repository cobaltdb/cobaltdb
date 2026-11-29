package catalog

import (
	"slices"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Top-N for ORDER BY ... LIMIT. A single-table SELECT with ORDER BY and
// LIMIT kept every row the WHERE passed, sorted them all and returned the
// first LIMIT + OFFSET: on a 1M row table that held the table (~540 MB)
// for a page of ten rows. scanTopN keeps the LIMIT + OFFSET best rows seen
// so far in a heap ordered as applyOrderBy orders rows (rowOrder), ties
// broken by scan position, so the rows kept are the first LIMIT + OFFSET
// rows of the stable sort of all rows, which the post-processing sorts
// and pages as before. A row that cannot enter
// the heap is dropped as it is read; a kept one is detached from the
// scan's blocks. With a backward index walk's reversed ties
// (indexBackwardTies) the later of two tied rows sorts first. The rows are
// returned in scan order, as the post-processing (which reverses them for
// such ties) expects. DISTINCT, windows and RLS (filtered after the scan)
// keep the full sort.

// maxTopNRows bounds the heap; larger pages sort every row.
const maxTopNRows = 1 << 20

var topNOff atomic.Bool

// SetTopN turns the ORDER BY ... LIMIT top-N on (the default) or off, for
// tests comparing it with the full sort; it returns a function restoring
// the previous setting.
func SetTopN(on bool) (restore func()) {
	prev := !topNOff.Swap(!on)
	return func() { topNOff.Store(!prev) }
}

type topNEntry struct {
	keys []orderKey
	seq  int
	row  []interface{}
}

// topNRows keeps the k smallest rows by (rowOrder, scan position).
type topNRows struct {
	order    *rowOrder
	k        int
	backward bool        // ties: the later row sorts first
	heap     []topNEntry // max-heap: heap[0] is the worst row kept
	seq      int
	scratch  []orderKey
}

// scanTopN returns the top-N collector of a single-table scan, or nil
// when the scan must keep every row.
func (c *Catalog) scanTopN(stmt *query.SelectStmt, args []interface{}, selectCols []selectColInfo, hasWindowFuncs, backwardTies bool) *topNRows {
	if topNOff.Load() || len(stmt.OrderBy) == 0 || stmt.Limit == nil || stmt.Distinct || hasWindowFuncs {
		return nil
	}
	if c.enableRLS && c.rlsManager != nil {
		return nil
	}
	v, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
	if err != nil {
		return nil
	}
	limit, ok := toInt(v)
	if !ok || limit <= 0 {
		return nil
	}
	k := int64(limit)
	if stmt.Offset != nil {
		ov, err := evaluateExpression(c, nil, nil, stmt.Offset, args)
		if err != nil {
			return nil
		}
		if off, ok := toInt(ov); ok && off > 0 {
			k += int64(off)
		}
	}
	if k > maxTopNRows {
		return nil
	}
	order := newRowOrder(selectCols, stmt.OrderBy)
	return &topNRows{order: order, k: int(k), backward: backwardTies, scratch: make([]orderKey, len(stmt.OrderBy))}
}

// worse reports whether entry a sorts after entry b.
func (t *topNRows) worse(a, b *topNEntry) bool {
	if c := t.order.compare(a.keys, b.keys); c != 0 {
		return c > 0
	}
	if t.backward {
		return a.seq < b.seq
	}
	return a.seq > b.seq
}

// offer considers the next scanned row.
func (t *topNRows) offer(row []interface{}) {
	seq := t.seq
	t.seq++
	if len(t.heap) == t.k {
		t.order.keysOf(row, t.scratch)
		// A tie with the worst row kept loses (it was read later) unless
		// the later of tied rows sorts first.
		if c := t.order.compare(t.scratch, t.heap[0].keys); c > 0 || (c == 0 && !t.backward) {
			return
		}
	}
	row = detachRow(row, nil)
	e := topNEntry{keys: make([]orderKey, len(t.scratch)), seq: seq, row: row}
	t.order.keysOf(row, e.keys)
	if len(t.heap) < t.k {
		t.heap = append(t.heap, e)
		t.up(len(t.heap) - 1)
		return
	}
	t.heap[0] = e
	t.down(0)
}

func (t *topNRows) up(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !t.worse(&t.heap[i], &t.heap[p]) {
			return
		}
		t.heap[i], t.heap[p] = t.heap[p], t.heap[i]
		i = p
	}
}

func (t *topNRows) down(i int) {
	n := len(t.heap)
	for {
		l, w := 2*i+1, i
		if l < n && t.worse(&t.heap[l], &t.heap[w]) {
			w = l
		}
		if r := l + 1; r < n && t.worse(&t.heap[r], &t.heap[w]) {
			w = r
		}
		if w == i {
			return
		}
		t.heap[i], t.heap[w] = t.heap[w], t.heap[i]
		i = w
	}
}

// rows returns the rows kept in scan order.
func (t *topNRows) rows() [][]interface{} {
	slices.SortFunc(t.heap, func(a, b topNEntry) int { return a.seq - b.seq })
	out := make([][]interface{}, len(t.heap))
	for i := range t.heap {
		out[i] = t.heap[i].row
	}
	return out
}
