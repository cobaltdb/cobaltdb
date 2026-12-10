package engine

import (
	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Top-level set operations with ORDER BY ... LIMIT. A streamed chain
// (executeUnionStreamed) sends its rows as read, which an ORDER BY
// forbids, so such a statement held both sides whole and sorted them:
// SELECT k FROM t UNION SELECT id FROM t ORDER BY 1 LIMIT 3 over 1M rows
// peaked at 410 MB. With a LIMIT the chain now streams into unionTopN,
// which keeps the LIMIT + OFFSET best rows met (by the ORDER BY, ties by
// arrival, as the stable full sort orders them), detached, and sends them
// sorted at the end. Repeats a UNION drops never reach it (the chain's
// key sets drop them first), so the rows it keeps are those the full sort
// would put first.

// maxUnionTopNRows bounds the LIMIT + OFFSET a streamed set operation
// with ORDER BY holds; larger pages are combined whole.
const maxUnionTopNRows = 1 << 16

// unionTopNPage reports the rows a top-level ORDER BY ... LIMIT keeps
// (LIMIT + OFFSET), and whether a streamed chain may keep them.
func unionTopNPage(stmt *query.UnionStmt, args []interface{}) (int, bool) {
	if stmt.Limit == nil {
		return 0, false
	}
	limit, ok := evalSetOpNumeric(stmt.Limit, args)
	if !ok || limit < 0 {
		return 0, false
	}
	offset := 0
	if stmt.Offset != nil {
		if n, ok := evalSetOpNumeric(stmt.Offset, args); ok && n > 0 {
			offset = n
		}
	}
	if limit > maxUnionTopNRows || offset > maxUnionTopNRows-limit {
		return 0, false
	}
	for _, ob := range stmt.OrderBy {
		switch ob.Expr.(type) {
		case *query.Identifier, *query.NumberLiteral:
		default:
			return 0, false
		}
	}
	return limit + offset, true
}

// unionTopN keeps the n first rows by an ORDER BY in a heap whose root is
// the worst row kept.
type unionTopN struct {
	order *unionOrder
	n     int
	heap  []unionTopEntry
	seq   int
	keys  []interface{} // scratch: an offered row's keys
	miss  []bool
}

type unionTopEntry struct {
	row  []interface{}
	keys []interface{}
	miss []bool
	seq  int
}

func newUnionTopN(order *unionOrder, n int) *unionTopN {
	w := len(order.orderBy)
	return &unionTopN{order: order, n: n, keys: make([]interface{}, w), miss: make([]bool, w)}
}

// worse reports whether a sorts after b.
func (t *unionTopN) worse(a, b *unionTopEntry) bool {
	if c := t.order.compare(a.keys, a.miss, b.keys, b.miss); c != 0 {
		return c > 0
	}
	return a.seq > b.seq
}

// offer considers the next row (a sink's: kept rows are copied).
func (t *unionTopN) offer(row []interface{}) {
	seq := t.seq
	t.seq++
	if t.n == 0 {
		return
	}
	if len(t.heap) == t.n {
		t.order.keys(row, t.keys, t.miss)
		if !t.worse(&t.heap[0], &unionTopEntry{keys: t.keys, miss: t.miss, seq: seq}) {
			return
		}
	}
	e := unionTopEntry{row: catalog.DetachRow(row), seq: seq}
	e.keys, e.miss = make([]interface{}, len(t.keys)), make([]bool, len(t.miss))
	t.order.keys(e.row, e.keys, e.miss) // keys of the copy, not the sink's buffers
	if len(t.heap) < t.n {
		t.heap = append(t.heap, e)
		t.up(len(t.heap) - 1)
		return
	}
	t.heap[0] = e
	t.down(0)
}

func (t *unionTopN) up(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if !t.worse(&t.heap[i], &t.heap[p]) {
			return
		}
		t.heap[i], t.heap[p] = t.heap[p], t.heap[i]
		i = p
	}
}

func (t *unionTopN) down(i int) {
	for {
		l, w := 2*i+1, i
		if l < len(t.heap) && t.worse(&t.heap[l], &t.heap[w]) {
			w = l
		}
		if r := l + 1; r < len(t.heap) && t.worse(&t.heap[r], &t.heap[w]) {
			w = r
		}
		if w == i {
			return
		}
		t.heap[i], t.heap[w] = t.heap[w], t.heap[i]
		i = w
	}
}

// rows returns the kept rows in order.
func (t *unionTopN) rows() [][]interface{} {
	h := t.heap
	out := make([][]interface{}, len(h))
	for k := len(h) - 1; k >= 0; k-- { // pop the worst first
		out[k] = h[0].row
		h[0] = h[len(h)-1]
		h = h[:len(h)-1]
		t.heap = h
		t.down(0)
	}
	return out
}
