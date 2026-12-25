package catalog

import (
	"slices"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// IN subqueries. `x IN (SELECT y ...)` kept the subquery's whole result
// (rows of one value each) for the statement and built a value set from
// it besides: SELECT COUNT(*) FROM t WHERE id IN (SELECT id FROM t WHERE
// k > 100) over 1M rows held 56 MB of rows and a 34 MB map, and peaked at
// 272 MB. IN reads only the first column, so runInSubquery reads the
// subquery through a row sink, a batch at a time, and keeps its values
// (inValues): integers as a sorted []int64 without repeats, which the
// value set searches, other values detached in a slice; with a row count
// and whether a NULL was met, that is all IN needs.

var inSubqueryStreamOff atomic.Bool

// SetInSubqueryStreaming turns reading IN subqueries through a row sink
// on (the default) or off, for tests comparing it with the held result;
// it returns a function restoring the previous setting.
func SetInSubqueryStreaming(on bool) func() {
	prev := !inSubqueryStreamOff.Swap(!on)
	return func() { inSubqueryStreamOff.Store(!prev) }
}

// inSubqueryBatches counts the batches IN subqueries took from a row sink
// (InSubqueryStreamedBatches).
var inSubqueryBatches atomic.Int64

// InSubqueryStreamedBatches is the number of row batches IN subqueries
// read through a row sink.
func InSubqueryStreamedBatches() int64 { return inSubqueryBatches.Load() }

// inValues collects the first column of a result as IN reads it.
type inValues struct {
	n        int  // rows
	hasNull  bool // a row's value is NULL
	intsOnly bool // every non-NULL value is an int64: they are in ints
	numbers  bool // a non-NULL value is a number (compared unfolded)
	ints     []int64
	vals     []interface{} // !intsOnly: the non-NULL values
}

func newInValues() *inValues { return &inValues{intsOnly: true} }

// addRow takes a row (its first value; detach: copy it, the row is a
// sink's).
func (b *inValues) addRow(row []interface{}, detach bool) {
	b.n++
	if len(row) == 0 {
		return
	}
	v := row[0]
	switch x := v.(type) {
	case nil:
		b.hasNull = true
		return
	case int64:
		b.numbers = true
		if b.intsOnly {
			b.ints = append(b.ints, x)
			return
		}
	default:
		if query.NumberCompared(v) {
			b.numbers = true
		}
		if b.intsOnly {
			b.intsOnly = false
			b.vals = make([]interface{}, 0, len(b.ints)+1)
			for _, i := range b.ints {
				b.vals = append(b.vals, i)
			}
			b.ints = nil
		}
		if detach {
			v = detachValue(v)
		}
	}
	b.vals = append(b.vals, v)
}

// done follows the last row: integers are sorted and repeats dropped.
func (b *inValues) done() {
	if !b.intsOnly {
		return
	}
	slices.Sort(b.ints)
	b.ints = slices.Compact(b.ints)
	if cap(b.ints) > 2*len(b.ints)+64 {
		b.ints = slices.Clone(b.ints) // let the grown array go
	}
}

// each passes the non-NULL values to fn until it returns false.
func (b *inValues) each(fn func(interface{}) bool) {
	if b.intsOnly {
		for _, i := range b.ints {
			if !fn(i) {
				return
			}
		}
		return
	}
	for _, v := range b.vals {
		if !fn(v) {
			return
		}
	}
}

// valueSet indexes the values, folded by fold (the caller folds the value
// it looks up).
func (b *inValues) valueSet(fold foldKind) *inValueSet {
	if b.intsOnly && !fold.on() {
		return &inValueSet{hasNull: b.hasNull, intsOnly: true, ints: b.ints}
	}
	vals := b.vals
	if b.intsOnly || fold.on() {
		vals = make([]interface{}, 0, len(b.vals)+len(b.ints))
		b.each(func(v interface{}) bool {
			vals = append(vals, fold.fold(v))
			return true
		})
	}
	return newKeyedValueSet(vals, b.hasNull)
}

// inSubqueryResult is an IN subquery's result: its column count and the
// values of its first column.
type inSubqueryResult struct {
	cols int
	vals *inValues

	mu   sync.Mutex
	sets map[foldKind]*inValueSet
}

// valueSet returns the value set of the result folded by fold, built on
// first use.
func (r *inSubqueryResult) valueSet(fold foldKind) *inValueSet {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s := r.sets[fold]; s != nil {
		return s
	}
	if r.sets == nil {
		r.sets = map[foldKind]*inValueSet{}
	}
	s := r.vals.valueSet(fold)
	r.sets[fold] = s
	return s
}

// runInSubquery runs an IN subquery (resolved: q with the outer row
// substituted) as runSubqueryResult does, cached for the statement when
// nothing was substituted, keeping only what IN reads.
func (c *Catalog) runInSubquery(q, resolved *query.SelectStmt, args []interface{}) (*inSubqueryResult, bool, error) {
	var cache *subqueryCache
	if !subqueryChanged(q, resolved) {
		if v, ok := c.subqueryCaches.Load(goroutineID()); ok {
			cache = v.(*subqueryCache)
			cache.mu.Lock()
			r, hit := cache.in[q]
			cache.mu.Unlock()
			if hit {
				return r, true, nil
			}
		}
	}
	r := &inSubqueryResult{cols: -1, vals: newInValues()}
	take := func(cols []string, rows [][]interface{}, detach bool) {
		r.cols = len(cols)
		if len(cols) > 1 {
			r.vals.n += len(rows) // 1241: the values are not read
			return
		}
		for _, row := range rows {
			r.vals.addRow(row, detach)
		}
	}
	unbind := func() {}
	if !inSubqueryStreamOff.Load() {
		unbind = BindRowSink(resolved, func(cols []string, rows [][]interface{}) error {
			inSubqueryBatches.Add(1)
			take(cols, rows, true)
			return nil
		})
	}
	cols, rows, err := c.selectLocked(resolved, args)
	unbind()
	if err != nil {
		return nil, false, err
	}
	if r.cols < 0 { // no sink took the rows
		take(cols, rows, false)
	}
	r.vals.done()
	if cache != nil {
		cache.mu.Lock()
		if cache.in == nil {
			cache.in = map[*query.SelectStmt]*inSubqueryResult{}
		}
		cache.in[q] = r
		cache.mu.Unlock()
	}
	return r, cache != nil, nil
}
