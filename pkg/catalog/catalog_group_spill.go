package catalog

import (
	"bufio"
	"container/heap"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"slices"
	"sort"
	"strconv"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// Spilled GROUP BY. A streamed GROUP BY (catalog_group_stream.go) holds
// one state per group: SELECT c, COUNT(*) FROM t GROUP BY c over 1M
// distinct values peaked at 660 MB. When every aggregate's state merges
// exactly (COUNT, MIN/MAX, GROUP_CONCAT, and SUM/AVG of an integer column
// or of a DECIMAL column of scale <= 15; DISTINCT ones too but
// GROUP_CONCAT, their values spilled with the groups,
// catalog_group_distinct_spill.go; a GROUP_CONCAT with ORDER BY or
// DISTINCT spills its held columns, heldAggregate) and the
// database has scratch files, the groups held past groupSpillBytes are
// written, sorted by group key, as a run to a scratch file and dropped
// (groupSpill). At the end the runs and the groups still held are merged by
// key (at most groupMergeFan sources at once, runs merged into longer ones
// first when there are more): a group met in several runs keeps the state
// of the earliest, its first row and its MIN/MAX ties (the latest's when
// the groups are read backward, groupFolder.backward), and the later ones
// are merged into it in run order (counts and sums added, GROUP_CONCAT
// parts appended up to group_concat_max_len, sumAccumulator.merge). Each
// group's result row (HAVING applied) is then put where the group would
// have been: in order of first appearance (groupState.seq), or by its
// GROUP BY values when MySQL's plan sorts the groups (groupsSortedByKey).
// Only the result rows are held at once, not the groups' states; with
// LIMIT (no DISTINCT) only the LIMIT + OFFSET rows that come first in
// ORDER BY order, ties (or every row, without ORDER BY) in group order
// (groupTopN), as the grouped ORDER BY then sorts them
// (applyGroupByPostProcessing).

// groupSpillBytes is the estimated size of the group states a streamed
// GROUP BY holds before it writes a run; COBALTDB_GROUP_SPILL_BYTES sets
// it (1 writes a run per batch) and 0 never writes runs.
var groupSpillBytes atomic.Int64

func init() {
	groupSpillBytes.Store(32 << 20)
	if v := os.Getenv("COBALTDB_GROUP_SPILL_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			groupSpillBytes.Store(n)
		}
	}
}

// SetGroupSpillBytes sets groupSpillBytes and returns a function restoring
// it (tests).
func SetGroupSpillBytes(n int64) func() {
	old := groupSpillBytes.Swap(n)
	return func() { groupSpillBytes.Store(old) }
}

// groupSpillRuns counts the runs grouped aggregates wrote
// (GroupSpillRunCount).
var groupSpillRuns atomic.Int64

// GroupSpillRunCount is the number of group runs GROUP BYs wrote to
// scratch files.
func GroupSpillRunCount() int64 { return groupSpillRuns.Load() }

// groupMergeFan is the number of group sources merged at once.
var groupMergeFan atomic.Int64

func init() { groupMergeFan.Store(64) }

// SetGroupMergeFan sets the number of group sources merged at once (at
// least 2) and returns a function restoring it (tests).
func SetGroupMergeFan(n int) func() {
	old := groupMergeFan.Swap(int64(max(n, 2)))
	return func() { groupMergeFan.Store(old) }
}

// groupSpill is a streamed GROUP BY's scratch file of group runs.
type groupSpill struct {
	prefix string
	file   *storage.ScratchFile
	size   int64
	runs   []sortRun
	druns  []sortRun     // the runs' DISTINCT values (catalog_group_distinct_spill.go)
	off    bool          // a value the codec does not take: no more runs
	rec    []interface{} // record being encoded
}

func (s *groupSpill) close() {
	if s != nil && s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
}

// newGroupSpill returns the spill of a streamed GROUP BY whose aggregates
// all merge exactly, or nil (the groups are held as before).
func (c *Catalog) newGroupSpill(table *TableDef, selectCols []selectColInfo) *groupSpill {
	return c.newGroupSpillFor(selectCols, func(name string) bool {
		idx := table.GetColumnIndex(name)
		return idx >= 0 && exactSumColumnDef(table.Columns[idx])
	})
}

// newGroupSpillFor is newGroupSpill with exactSum telling the columns
// whose SUM/AVG merge exactly.
func (c *Catalog) newGroupSpillFor(selectCols []selectColInfo, exactSum func(name string) bool) *groupSpill {
	p := c.scratchPrefix.Load()
	if p == nil || *p == "" {
		return nil
	}
	for _, ci := range selectCols {
		if !ci.isAggregate {
			continue
		}
		switch ci.aggregateType {
		case "MIN", "MAX", "COUNT":
		case "GROUP_CONCAT":
			// One held (heldAggregate) spills its held rows' columns
			// with the group, and the runs' rows are put together in
			// run order (mergeState).
		case "SUM", "AVG":
			if ci.approxArg || ci.aggregateExpr != nil || !exactSum(ci.aggregateCol) {
				return nil
			}
		default:
			return nil
		}
	}
	return &groupSpill{prefix: *p}
}

// exactSumColumnDef reports an integer column, or a DECIMAL one whose
// values a sum keeps exact (scale up to maxExactDecimals): partial sums of
// its values add up to the full pass's sum.
func exactSumColumnDef(col ColumnDef) bool {
	if col.Type == "INTEGER" {
		return true
	}
	if col.SQLType == "" {
		return false
	}
	l := declaredLimitsFor(col.SQLType)
	return l.isDecimal && l.scale <= maxExactDecimals
}

// spilled reports that the folder's groups went to runs.
func (g *groupFolder) spilled() bool { return g.spill != nil && len(g.spill.runs) > 0 }

// noteStateBytes adds a new group's estimated size to the groups held.
func (g *groupFolder) noteStateBytes(key string, st *groupState) {
	g.bytes += int64(160+2*len(key)+16*len(st.first)) + int64(48*len(st.accs))
}

// spillGroups writes the groups held as a run, sorted by key; false when
// a value cannot be written (the groups stay held, and later ones too).
func (g *groupFolder) spillGroups(states map[string]*groupState) (bool, error) {
	s := g.spill
	keys := make([]string, 0, len(states))
	for k := range states {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if s.file == nil {
		f, err := storage.CreateScratchFile(fmt.Sprintf("%s%d-g%d", s.prefix, os.Getpid(), spillFiles.Add(1)))
		if err != nil {
			return false, fmt.Errorf("group spill: %w", err)
		}
		s.file = f
	}
	w := &groupRunWriter{s: s, at: s.size}
	bw := bufio.NewWriterSize(w, 1<<20)
	var enc []byte
	for _, k := range keys {
		var err error
		if enc, err = g.appendGroupRecord(enc[:0], k, states[k]); err != nil {
			if errors.Is(err, errSortValueType) {
				s.off = true // the bytes written past s.size are dropped
				return false, nil
			}
			return false, err
		}
		if _, err := bw.Write(enc); err != nil {
			return false, err
		}
	}
	if err := bw.Flush(); err != nil {
		return false, err
	}
	run := sortRun{off: s.size, n: w.at - s.size}
	var drun sortRun
	if accs := g.distinctAccs(); len(accs) > 0 {
		// The groups' DISTINCT values follow as a run of their own.
		drun.off = w.at
		if err := g.writeDistinctRun(bw, newDistinctSets(states, keys, accs, false)); err != nil {
			if errors.Is(err, errSortValueType) {
				s.off = true
				return false, nil
			}
			return false, err
		}
		if err := bw.Flush(); err != nil {
			return false, err
		}
		drun.n = w.at - drun.off
		s.druns = append(s.druns, drun)
	}
	s.runs = append(s.runs, run)
	s.size = w.at
	groupSpillRuns.Add(1)
	return true, nil
}

// groupRunWriter writes a run at the end of the spill's file.
type groupRunWriter struct {
	s  *groupSpill
	at int64
}

func (w *groupRunWriter) Write(p []byte) (int, error) {
	n, err := storage.WriteFullAt(w.s.file, p, w.at)
	w.at += int64(n)
	if err != nil {
		return n, fmt.Errorf("group spill: %w", err)
	}
	return n, nil
}

// appendGroupRecord encodes a group: its key, sequence number, first row
// and accumulators.
func (g *groupFolder) appendGroupRecord(b []byte, key string, st *groupState) ([]byte, error) {
	rec := append(g.spill.rec[:0], key, st.seq, int64(len(st.first)))
	rec = append(rec, st.first...)
	for k := range st.accs {
		a := &st.accs[k]
		rec = append(rec, a.count, a.ext)
		if s := a.sum; s != nil {
			var exact interface{}
			if s.exact != nil {
				exact = s.exact.RatString()
			}
			rec = append(rec, true, s.has, s.isFloat, s.isum, s.fsum, int64(s.scale), s.inexact, exact)
		} else {
			rec = append(rec, false)
		}
		if m := a.more; m != nil {
			rec = append(rec, true, int64(m.plen), m.cut, int64(len(m.parts)))
			for _, p := range m.parts {
				rec = append(rec, p)
			}
			rec = append(rec, int64(len(m.held)))
			rec = append(rec, m.held...)
		} else {
			rec = append(rec, false)
		}
	}
	g.spill.rec = rec
	b, err := appendSortRow(b, rec)
	clear(rec)
	return b, err
}

// decodeGroupRecord reads a group appendGroupRecord wrote.
func (g *groupFolder) decodeGroupRecord(rec []interface{}) (string, *groupState, error) {
	pos := 0
	bad := false
	next := func() interface{} {
		if pos >= len(rec) {
			bad = true
			return nil
		}
		v := rec[pos]
		pos++
		return v
	}
	asInt := func() int64 {
		v, ok := next().(int64)
		bad = bad || !ok
		return v
	}
	asBool := func() bool {
		v, ok := next().(bool)
		bad = bad || !ok
		return v
	}
	key, ok := next().(string)
	bad = bad || !ok
	st := &groupState{seq: asInt()}
	nf := asInt()
	if bad || nf < 0 || int(nf) > len(rec)-pos {
		return "", nil, errCorruptSortRun
	}
	st.first = append([]interface{}(nil), rec[pos:pos+int(nf)]...)
	pos += int(nf)
	if g.nAgg == 1 {
		st.accs = st.one1[:]
	} else {
		st.accs = make([]groupAcc, g.nAgg)
	}
	for k := range st.accs {
		a := &st.accs[k]
		a.count = asInt()
		a.ext = next()
		if asBool() {
			ci := g.folded[g.accCols[k]]
			s := &sumAccumulator{approx: ci.approxArg, declScale: ci.argScale, hasDecl: ci.argScaleOK, roundArg: ci.roundArg, quiet: ci.quietArg}
			s.has, s.isFloat, s.isum = asBool(), asBool(), asInt()
			s.fsum, ok = next().(float64)
			bad = bad || !ok
			s.scale = int(asInt())
			s.inexact = asBool()
			if r, ok := next().(string); ok {
				if s.exact, ok = new(big.Rat).SetString(r); !ok {
					bad = true
				}
			}
			a.sum = s
		}
		if asBool() {
			m := &groupAccMore{plen: int(asInt()), cut: asBool()}
			n := asInt()
			if n < 0 || int(n) > len(rec)-pos {
				return "", nil, errCorruptSortRun
			}
			m.parts = make([]string, n)
			for i := range m.parts {
				m.parts[i], ok = next().(string)
				bad = bad || !ok
			}
			n = asInt()
			if n < 0 || int(n) > len(rec)-pos {
				return "", nil, errCorruptSortRun
			}
			if n > 0 {
				m.held = append([]interface{}(nil), rec[pos:pos+int(n)]...)
				pos += int(n)
			}
			a.more = m
		}
	}
	if bad || pos != len(rec) {
		return "", nil, errCorruptSortRun
	}
	return key, st, nil
}

// mergeState folds src, a later stretch of the rows of dst's group, into
// dst.
func (g *groupFolder) mergeState(dst, src *groupState) {
	if g.backward {
		dst.first = src.first // the later rows' last one is the first of a backward read
	}
	for k := range dst.accs {
		ci := g.folded[g.accCols[k]]
		d, s := &dst.accs[k], &src.accs[k]
		switch ci.aggregateType {
		case "COUNT":
			d.count += s.count
		case "SUM":
			d.sum.merge(s.sum)
		case "AVG":
			d.sum.merge(s.sum)
			d.count += s.count
		case "MIN":
			if s.ext != nil && (d.ext == nil || g.replaces(minMaxCompare(ci.folds, s.ext, d.ext), -1)) {
				d.ext = s.ext
			}
		case "MAX":
			if s.ext != nil && (d.ext == nil || g.replaces(minMaxCompare(ci.folds, s.ext, d.ext), 1)) {
				d.ext = s.ext
			}
		case "GROUP_CONCAT":
			m := d.more
			if heldAggregate(ci) {
				m.held = append(m.held, s.more.held...)
				continue
			}
			for _, part := range s.more.parts {
				if m.cut {
					break
				}
				if len(m.parts) > 0 {
					m.plen += len(groupConcatSeparatorFromInfo(ci))
				}
				m.plen += len(part)
				m.parts = append(m.parts, part)
				m.cut = g.concatMax >= 0 && m.plen > g.concatMax
			}
		}
	}
}

// merge adds b, the sum of later values of the same integer or DECIMAL
// argument (exactSumColumnDef), to a. Integer sums add exactly (past BIGINT
// as exact numbers, as add does), and DECIMAL float sums, rounded to their
// scale by result, give the same decimal however they are split; a sum
// that would pass the digits a float64 carries at its scale continues
// exactly (floatSumLosesDigits).
func (a *sumAccumulator) merge(b *sumAccumulator) {
	if b == nil || !b.has {
		return
	}
	if !a.has {
		a.isum, a.fsum, a.isFloat, a.has, a.scale, a.inexact = b.isum, b.fsum, b.isFloat, true, b.scale, b.inexact
		if b.exact != nil {
			a.exact = new(big.Rat).Set(b.exact)
		}
		return
	}
	scale := max(a.scale, b.scale)
	if a.exact == nil && b.exact == nil {
		if !a.isFloat && !b.isFloat {
			if s := a.isum + b.isum; (b.isum >= 0) == (s >= a.isum) {
				a.isum = s
				return
			}
		} else if scale < len(pow10Table) {
			fa, fb := a.fsum, b.fsum
			if !a.isFloat {
				fa = float64(a.isum)
			}
			if !b.isFloat {
				fb = float64(b.isum)
			}
			if scale == 0 || a.approx || (math.Abs(fa)+math.Abs(fb))*pow10Table[scale] < 1<<49 {
				a.fsum, a.isFloat, a.scale = fa+fb, true, scale
				a.inexact = a.inexact || b.inexact
				return
			}
		}
	}
	ra, rb := a.exactSoFar(), b.exactSoFar()
	if a.exact != nil {
		ra = a.exact
	}
	if b.exact != nil {
		rb = b.exact
	}
	a.exact = new(big.Rat).Add(ra, rb)
	a.scale = scale
	a.inexact = a.inexact || b.inexact
}

// groupCursor reads one source of a group merge: a run, or the groups
// still held (mem, in key order).
type groupCursor struct {
	src  int
	r    *bufio.Reader
	keys []string
	mem  map[string]*groupState
	key  string
	st   *groupState
}

func (cur *groupCursor) advance(g *groupFolder) (bool, error) {
	if cur.r == nil {
		if len(cur.keys) == 0 {
			return false, nil
		}
		cur.key, cur.st = cur.keys[0], cur.mem[cur.keys[0]]
		delete(cur.mem, cur.keys[0])
		cur.keys = cur.keys[1:]
		return true, nil
	}
	rec, err := readSortRow(cur.r)
	if err == io.EOF {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("group spill: %w", err)
	}
	if cur.key, cur.st, err = g.decodeGroupRecord(rec); err != nil {
		return false, fmt.Errorf("group spill: %w", err)
	}
	return true, nil
}

// groupMerger merges sources by key, earlier sources first among equal
// keys.
type groupMerger struct {
	g    *groupFolder
	heap []*groupCursor
}

func (m *groupMerger) Len() int { return len(m.heap) }
func (m *groupMerger) Less(i, j int) bool {
	a, b := m.heap[i], m.heap[j]
	if a.key != b.key {
		return a.key < b.key
	}
	return a.src < b.src
}
func (m *groupMerger) Swap(i, j int) { m.heap[i], m.heap[j] = m.heap[j], m.heap[i] }
func (m *groupMerger) Push(x any)    { m.heap = append(m.heap, x.(*groupCursor)) }
func (m *groupMerger) Pop() any {
	n := len(m.heap)
	cur := m.heap[n-1]
	m.heap = m.heap[:n-1]
	return cur
}

// newGroupMerger merges runs, and the groups held (mem) after them.
func (g *groupFolder) newGroupMerger(runs []sortRun, mem map[string]*groupState) (*groupMerger, error) {
	m := &groupMerger{g: g}
	add := func(cur *groupCursor) error {
		ok, err := cur.advance(g)
		if ok {
			m.heap = append(m.heap, cur)
		}
		return err
	}
	for i, r := range runs {
		if err := add(&groupCursor{src: i, r: bufio.NewReaderSize(io.NewSectionReader(g.spill.file, r.off, r.n), 64<<10)}); err != nil {
			return nil, err
		}
	}
	if mem != nil {
		keys := make([]string, 0, len(mem))
		for k := range mem {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if err := add(&groupCursor{src: len(runs), keys: keys, mem: mem}); err != nil {
			return nil, err
		}
	}
	heap.Init(m)
	return m, nil
}

// next returns the next group in key order, its states merged.
func (m *groupMerger) next() (string, *groupState, bool, error) {
	if len(m.heap) == 0 {
		return "", nil, false, nil
	}
	step := func() error {
		ok, err := m.heap[0].advance(m.g)
		if err != nil {
			return err
		}
		if ok {
			heap.Fix(m, 0)
		} else {
			heap.Pop(m)
		}
		return nil
	}
	key, st := m.heap[0].key, m.heap[0].st
	if err := step(); err != nil {
		return "", nil, false, err
	}
	for len(m.heap) > 0 && m.heap[0].key == key {
		m.g.mergeState(st, m.heap[0].st)
		if err := step(); err != nil {
			return "", nil, false, err
		}
	}
	return key, st, true, nil
}

// mergeGroupRuns merges runs (consecutive) into one new run.
func (g *groupFolder) mergeGroupRuns(runs []sortRun) (sortRun, error) {
	s := g.spill
	m, err := g.newGroupMerger(runs, nil)
	if err != nil {
		return sortRun{}, err
	}
	w := &groupRunWriter{s: s, at: s.size}
	bw := bufio.NewWriterSize(w, 1<<20)
	var enc []byte
	for {
		key, st, ok, err := m.next()
		if err != nil {
			return sortRun{}, err
		}
		if !ok {
			break
		}
		if enc, err = g.appendGroupRecord(enc[:0], key, st); err != nil {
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

// spilledGroupResultRows is groupStateResultRows for groups that went to
// runs: the runs and the groups still held (states) are merged, and the
// result rows put in the groups' order. With em the rows are put in that
// order by an external sort (placementSort) and go to em; none are
// returned.
func (c *Catalog) spilledGroupResultRows(g *groupFolder, states map[string]*groupState, stmt *query.SelectStmt, selectCols []selectColInfo, table *TableDef, args []interface{}, specs []groupBySpec, em *groupRowEmitter) ([][]interface{}, error) {
	aggIdx := aggregateIndexes(selectCols)
	top, topN := c.groupTopN(stmt, selectCols, table.Columns, table, args)
	return c.mergeSpilledGroups(g, states, stmt, len(selectCols), table.Columns, args, specs, c.groupsSortedByKey(table, stmt, specs, 2), top, topN, func(st *groupState) ([]interface{}, bool, error) {
		return c.groupStateRow(g, st, aggIdx, stmt, selectCols, table, args)
	}, em)
}

// mergeSpilledGroups merges the runs and the groups held, makes each
// group's result row with rowOf (keep false: HAVING drops it) and returns
// the rows in the groups' order: by their GROUP BY values (columns' specs
// over the first row) when byKey, then first appearance; with top only
// the first topN by its order. With em the rows go to it instead.
func (c *Catalog) mergeSpilledGroups(g *groupFolder, states map[string]*groupState, stmt *query.SelectStmt, width int, columns []ColumnDef, args []interface{}, specs []groupBySpec, byKey bool, top *groupRowOrder, topN int, rowOf func(*groupState) ([]interface{}, bool, error), em *groupRowEmitter) ([][]interface{}, error) {
	defer g.spill.close()
	for fan := int(groupMergeFan.Load()); len(g.spill.runs)+1 > fan; {
		merged, err := g.mergeGroupRuns(g.spill.runs[:fan])
		if err != nil {
			return nil, err
		}
		g.spill.runs = append([]sortRun{merged}, g.spill.runs[fan:]...)
	}
	dm, daccs, err := g.distinctMergerFor(states)
	if err != nil {
		return nil, err
	}
	m, err := g.newGroupMerger(g.spill.runs, states)
	if err != nil {
		return nil, err
	}
	type placed struct {
		seq   int64
		keys  []interface{}
		row   []interface{}
		okeys []interface{} // ORDER BY keys (top)
		miss  []bool
	}
	place := func(a, b *placed) int {
		if byKey {
			for i := 0; i < len(a.keys) && i < len(b.keys); i++ {
				if cmp := compareValues(a.keys[i], b.keys[i]); cmp != 0 {
					if i < len(specs) && specs[i].desc {
						return -cmp
					}
					return cmp
				}
			}
		}
		switch {
		case a.seq < b.seq:
			return -1
		case a.seq > b.seq:
			return 1
		}
		return 0
	}
	var out []placed
	var ps *sortedScan
	if em != nil {
		ps = c.placementSort(width, specs, byKey)
		defer ps.close()
	}
	byTop := func(a, b placed) int {
		if cmp := top.compare(a.okeys, a.miss, b.okeys, b.miss); cmp != 0 {
			return cmp
		}
		return place(&a, &b)
	}
	for {
		key, st, ok, err := m.next()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		if dm != nil {
			g.resetDistinct(st, daccs)
			if err := g.foldDistinct(dm, key, st); err != nil {
				return nil, err
			}
		}
		row, keep, err := rowOf(st)
		if err != nil {
			return nil, err
		}
		if !keep {
			continue
		}
		if ps != nil {
			// groupRowEmitterFor took byKey only for GROUP BY columns,
			// whose key values cannot fail.
			var keys []interface{}
			if byKey {
				if keys, err = c.groupKeyValues(columns, args, specs, g.firstRow(st)); err != nil {
					return nil, err
				}
			}
			ext := make([]interface{}, 0, len(row)+len(keys)+1)
			ext = append(append(append(ext, row...), keys...), st.seq)
			if err := ps.add(ext); err != nil {
				return nil, err
			}
			continue
		}
		p := placed{seq: st.seq, row: row}
		if byKey {
			if p.keys, err = c.groupKeyValues(columns, args, specs, g.firstRow(st)); err != nil {
				byKey = false // as groupOrderByKey: first appearance
			}
		}
		if top != nil {
			p.okeys, p.miss = make([]interface{}, len(stmt.OrderBy)), make([]bool, len(stmt.OrderBy))
			top.keysOf(row, p.okeys, p.miss)
		}
		out = append(out, p)
		if top != nil && len(out) >= 2*topN+1024 {
			slices.SortFunc(out, byTop)
			clear(out[topN:])
			out = out[:topN]
		}
	}
	if ps != nil {
		return nil, ps.finish(func(row []interface{}) (bool, error) {
			return false, em.add(row)
		})
	}
	if top != nil {
		// Placement keys are complete only now (byKey may have been
		// turned off): sort by them again before cutting.
		slices.SortFunc(out, byTop)
		if len(out) > topN {
			clear(out[topN:])
			out = out[:topN]
		}
	}
	slices.SortFunc(out, func(a, b placed) int { return place(&a, &b) })
	rows := make([][]interface{}, len(out))
	for i := range out {
		rows[i] = out[i].row
	}
	return rows, nil
}

// groupTopN returns the order of a grouped statement's ORDER BY (none:
// every row ties) and its LIMIT + OFFSET when only that many of its rows
// are returned (no DISTINCT, a LIMIT of at most maxStreamTopNRows rows),
// else nil. The order is read with the marks the grouped ORDER BY gets
// (ENUM positions, folded columns), on a copy of the select columns.
// table (nil for joins) marks ENUM columns.
func (c *Catalog) groupTopN(stmt *query.SelectStmt, selectCols []selectColInfo, columns []ColumnDef, table *TableDef, args []interface{}) (*groupRowOrder, int) {
	if stmt.Limit == nil || stmt.Distinct {
		return nil, 0
	}
	v, err := evaluateExpression(c, nil, nil, stmt.Limit, args)
	if err != nil {
		return nil, 0
	}
	limit, ok := toInt(v)
	if !ok || limit < 0 {
		return nil, 0
	}
	n := int64(limit)
	if stmt.Offset != nil {
		if v, err := evaluateExpression(c, nil, nil, stmt.Offset, args); err == nil {
			if off, ok := toInt(v); ok && off > 0 {
				n += int64(off)
			}
		}
	}
	if n > maxStreamTopNRows {
		return nil, 0
	}
	cols := slices.Clone(selectCols)
	if table != nil {
		markEnumSelectCols(cols, table)
	}
	c.markGroupOrderByFolds(stmt, cols, columns)
	return newGroupRowOrder(cols, stmt.OrderBy), int(n)
}
