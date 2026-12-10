package catalog

import (
	"bufio"
	"container/heap"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
)

// DISTINCT aggregates of spilled groups. A streamed DISTINCT aggregate
// keeps the set of values its group met (groupAccMore.seen): SELECT k,
// COUNT(DISTINCT c) FROM t GROUP BY k over 1M rows held 860 MB, and
// SELECT COUNT(DISTINCT c) FROM t, one group, 348 MB. When a GROUP BY
// spills (catalog_group_spill.go), COUNT(DISTINCT ...) and SUM/AVG
// (DISTINCT ...) of a column whose sums merge exactly (exactSumColumn)
// spill too: with each run of groups goes a run of their distinct values,
// (group key, accumulator, value key, value) sorted, and the groups'
// counts and sums are dropped. At the end the value runs, and the sets of
// the groups still held, are merged in that order, each value counted
// once per group, the first met (the earliest run's) kept, and folded
// into the group as the merge of group runs reaches it (both merges go by
// group key): no group's set is held whole. SUM/AVG then add the values
// in key order, which gives the same exact sum.

// distinctTuple is one distinct value of a group's DISTINCT aggregate.
type distinctTuple struct {
	group string
	acc   int64 // accumulator (aggregateIndexes)
	key   string
	val   interface{} // SUM/AVG only
}

func (a *distinctTuple) cmp(b *distinctTuple) int {
	if c := strings.Compare(a.group, b.group); c != 0 {
		return c
	}
	if a.acc != b.acc {
		if a.acc < b.acc {
			return -1
		}
		return 1
	}
	return strings.Compare(a.key, b.key)
}

// distinctAccs lists the folder's DISTINCT accumulators whose values are
// sets (MIN/MAX DISTINCT are plain MIN/MAX).
func (g *groupFolder) distinctAccs() []int {
	var out []int
	for k, i := range g.accCols {
		ci := g.selectCols[i]
		if ci.isDistinct && ci.aggregateType != "MIN" && ci.aggregateType != "MAX" && !heldAggregate(ci) {
			out = append(out, k)
		}
	}
	return out
}

// distinctSets passes the distinct values of the groups in states, in
// order (groups by key, then accumulators, then value keys), one set
// sorted at a time; drop drops each set once it is taken. The states are
// taken at the start (the group merge drops them from states).
type distinctSets struct {
	keys []string      // groups left, in order
	sts  []*groupState // their states
	accs []int
	ai   int // next accumulator of keys[0]
	drop bool

	gk   string
	acc  int
	vals map[string]interface{}
	buf  []string // the current set's value keys, sorted
	pos  int
}

func newDistinctSets(states map[string]*groupState, keys []string, accs []int, drop bool) *distinctSets {
	sts := make([]*groupState, len(keys))
	for i, k := range keys {
		sts[i] = states[k]
	}
	return &distinctSets{keys: keys, sts: sts, accs: accs, drop: drop}
}

func (d *distinctSets) next() (distinctTuple, bool) {
	for d.pos >= len(d.buf) {
		if len(d.keys) == 0 {
			return distinctTuple{}, false
		}
		if d.ai == len(d.accs) {
			d.keys, d.sts, d.ai = d.keys[1:], d.sts[1:], 0
			continue
		}
		k := d.accs[d.ai]
		d.ai++
		m := d.sts[0].accs[k].more
		if m == nil {
			continue
		}
		d.buf, d.pos = d.buf[:0], 0
		for vk := range m.seen {
			d.buf = append(d.buf, vk)
		}
		for vk := range m.vals {
			d.buf = append(d.buf, vk)
		}
		slices.Sort(d.buf)
		d.gk, d.acc, d.vals = d.keys[0], k, m.vals
		if d.drop {
			m.seen, m.vals = nil, nil
		}
	}
	vk := d.buf[d.pos]
	d.pos++
	return distinctTuple{group: d.gk, acc: int64(d.acc), key: vk, val: d.vals[vk]}, true
}

// appendDistinctRecord encodes a value as a run's record.
func (g *groupFolder) appendDistinctRecord(b []byte, t *distinctTuple) ([]byte, error) {
	rec := append(g.spill.rec[:0], t.group, t.acc, t.key, t.val)
	g.spill.rec = rec
	b, err := appendSortRow(b, rec)
	clear(rec)
	return b, err
}

func decodeDistinctRecord(rec []interface{}) (distinctTuple, error) {
	if len(rec) != 4 {
		return distinctTuple{}, errCorruptSortRun
	}
	gk, ok1 := rec[0].(string)
	acc, ok2 := rec[1].(int64)
	vk, ok3 := rec[2].(string)
	if !ok1 || !ok2 || !ok3 {
		return distinctTuple{}, errCorruptSortRun
	}
	return distinctTuple{group: gk, acc: acc, key: vk, val: rec[3]}, nil
}

// resetDistinct drops what a group's DISTINCT accumulators counted: the
// value runs count them again.
func (g *groupFolder) resetDistinct(st *groupState, accs []int) {
	for _, k := range accs {
		a := &st.accs[k]
		a.count = 0
		if a.sum != nil {
			ci := g.folded[g.accCols[k]]
			a.sum = &sumAccumulator{approx: ci.approxArg}
			if ci.aggregateType == "AVG" {
				a.sum.declScale, a.sum.hasDecl = ci.argScale, ci.argScaleOK
			}
		}
		if a.more != nil {
			a.more.seen, a.more.vals = nil, nil
		}
	}
}

// distinctCursor reads one source of a value merge: a run, or the sets
// of the groups still held (mem).
type distinctCursor struct {
	src int
	r   *bufio.Reader
	mem *distinctSets
	t   distinctTuple
}

func (cur *distinctCursor) advance() (bool, error) {
	if cur.r == nil {
		var ok bool
		cur.t, ok = cur.mem.next()
		return ok, nil
	}
	rec, err := readSortRow(cur.r)
	if err == io.EOF {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("group spill: %w", err)
	}
	if cur.t, err = decodeDistinctRecord(rec); err != nil {
		return false, fmt.Errorf("group spill: %w", err)
	}
	return true, nil
}

// distinctMerger merges value sources, earlier sources first among equal
// values.
type distinctMerger struct {
	heap []*distinctCursor
}

func (m *distinctMerger) Len() int { return len(m.heap) }
func (m *distinctMerger) Less(i, j int) bool {
	if c := m.heap[i].t.cmp(&m.heap[j].t); c != 0 {
		return c < 0
	}
	return m.heap[i].src < m.heap[j].src
}
func (m *distinctMerger) Swap(i, j int) { m.heap[i], m.heap[j] = m.heap[j], m.heap[i] }
func (m *distinctMerger) Push(x any)    { m.heap = append(m.heap, x.(*distinctCursor)) }
func (m *distinctMerger) Pop() any {
	n := len(m.heap)
	cur := m.heap[n-1]
	m.heap = m.heap[:n-1]
	return cur
}

func (g *groupFolder) newDistinctMerger(runs []sortRun, mem *distinctSets) (*distinctMerger, error) {
	m := &distinctMerger{}
	add := func(cur *distinctCursor) error {
		ok, err := cur.advance()
		if ok {
			m.heap = append(m.heap, cur)
		}
		return err
	}
	for i, r := range runs {
		if err := add(&distinctCursor{src: i, r: bufio.NewReaderSize(io.NewSectionReader(g.spill.file, r.off, r.n), 64<<10)}); err != nil {
			return nil, err
		}
	}
	if mem != nil {
		if err := add(&distinctCursor{src: len(runs), mem: mem}); err != nil {
			return nil, err
		}
	}
	heap.Init(m)
	return m, nil
}

// peek is the next value in order (nil at the end).
func (m *distinctMerger) peek() *distinctTuple {
	if len(m.heap) == 0 {
		return nil
	}
	return &m.heap[0].t
}

// next returns the next value, once (equal values of later sources are
// skipped).
func (m *distinctMerger) next() (distinctTuple, bool, error) {
	if len(m.heap) == 0 {
		return distinctTuple{}, false, nil
	}
	t := m.heap[0].t
	for {
		ok, err := m.heap[0].advance()
		if err != nil {
			return distinctTuple{}, false, err
		}
		if ok {
			heap.Fix(m, 0)
		} else {
			heap.Pop(m)
		}
		if len(m.heap) == 0 || m.heap[0].t.cmp(&t) != 0 {
			return t, true, nil
		}
	}
}

// foldDistinct counts the values of group key into st, whose DISTINCT
// accumulators were reset; values of groups before key (none: every
// group has a state) are skipped.
func (g *groupFolder) foldDistinct(m *distinctMerger, key string, st *groupState) error {
	for {
		p := m.peek()
		if p == nil || p.group > key {
			return nil
		}
		t, _, err := m.next()
		if err != nil {
			return err
		}
		if t.group != key || t.acc < 0 || int(t.acc) >= len(st.accs) {
			continue
		}
		i := g.accCols[t.acc]
		ci := g.selectCols[i]
		acc := &st.accs[t.acc]
		if ci.aggregateType == "COUNT" {
			acc.count++
			continue
		}
		g.foldValue(acc, i, ci, t.val)
	}
}

// writeDistinctRun writes the values sets passes to bw.
func (g *groupFolder) writeDistinctRun(bw *bufio.Writer, sets *distinctSets) error {
	var enc []byte
	for {
		t, ok := sets.next()
		if !ok {
			return nil
		}
		var err error
		if enc, err = g.appendDistinctRecord(enc[:0], &t); err != nil {
			return err
		}
		if _, err := bw.Write(enc); err != nil {
			return err
		}
	}
}

// mergeDistinctRuns merges value runs (consecutive) into one new run,
// each value once.
func (g *groupFolder) mergeDistinctRuns(runs []sortRun) (sortRun, error) {
	s := g.spill
	m, err := g.newDistinctMerger(runs, nil)
	if err != nil {
		return sortRun{}, err
	}
	w := &groupRunWriter{s: s, at: s.size}
	bw := bufio.NewWriterSize(w, 1<<20)
	var enc []byte
	for {
		t, ok, err := m.next()
		if err != nil {
			return sortRun{}, err
		}
		if !ok {
			break
		}
		if enc, err = g.appendDistinctRecord(enc[:0], &t); err != nil {
			return sortRun{}, err
		}
		if _, err := bw.Write(enc); err != nil {
			return sortRun{}, err
		}
	}
	if err := bw.Flush(); err != nil {
		return sortRun{}, err
	}
	out := sortRun{off: s.size, n: w.at - s.size}
	s.size = w.at
	groupSpillRuns.Add(1)
	return out, nil
}

// distinctMergerFor merges the value runs, and the sets of the groups
// still held (states) after them, merging runs first while there are more
// than the fan takes; nil without DISTINCT accumulators.
func (g *groupFolder) distinctMergerFor(states map[string]*groupState) (*distinctMerger, []int, error) {
	accs := g.distinctAccs()
	if len(accs) == 0 {
		return nil, nil, nil
	}
	s := g.spill
	for fan := int(groupMergeFan.Load()); len(s.druns)+1 > fan; {
		merged, err := g.mergeDistinctRuns(s.druns[:fan])
		if err != nil {
			return nil, nil, err
		}
		s.druns = append([]sortRun{merged}, s.druns[fan:]...)
	}
	keys := make([]string, 0, len(states))
	for k := range states {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	m, err := g.newDistinctMerger(s.druns, newDistinctSets(states, keys, accs, true))
	if err != nil {
		return nil, nil, err
	}
	return m, accs, nil
}
