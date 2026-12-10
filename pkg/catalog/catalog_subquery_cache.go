package catalog

import (
	"cmp"
	"hash/maphash"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Uncorrelated subqueries. An expression subquery (IN, EXISTS, scalar,
// ANY/ALL) was run again for every row of the outer query, so
// `WHERE x IN (SELECT id FROM t WHERE ...)` over 100,000 rows ran the inner
// query 100,000 times and hit the query timeout. A subquery that references
// no column of the outer row now runs once per statement: its result is
// kept in a cache bound to the executing goroutine for the duration of a
// top-level catalog call (Select, Insert, Update, Delete, CTE queries;
// bindSubqueryCache), keyed by the subquery's AST node. Each call, and so
// each autocommit retry, starts with an empty cache. Workers of a parallel
// scan or grouping run on other goroutines; they borrow the statement's
// cache for their chunk (lendSubqueryCache).

type subqueryResult struct {
	cols []string
	rows [][]interface{}

	setOnce sync.Once
	set     *inValueSet

	rowIdxOnce sync.Once
	rowIdx     *rowInIndex
}

type subqueryCache struct {
	mu      sync.Mutex
	results map[*query.SelectStmt]*subqueryResult
	in      map[*query.SelectStmt]*inSubqueryResult // IN subqueries (catalog_in_subquery.go)
	inLists map[*query.InExpr]*inListSet
	adhoc   map[string]*adhocProbe            // statement indexes (catalog_adhoc_index.go)
	exists  map[*query.SelectStmt]*existsPlan // EXISTS semi-joins (catalog_exists_semijoin.go)
	fts     map[string]*ftsStats              // MATCH relevance statistics (catalog_fulltext_match.go)
	// readOnly: the call is a SELECT, which writes no tree.
	readOnly bool
	// limited: the SELECT has a LIMIT and no grouping or aggregate, so it
	// may read few rows (EXISTS probes the inner index first).
	limited bool
}

// inListSet is the value set of an IN list of constants, built for the
// statement's arguments (args, compared by identity).
type inListSet struct {
	args []interface{}
	fold foldKind
	set  *inValueSet
}

// bindSubqueryCache gives the calling goroutine a subquery cache until the
// returned function runs; a nested call keeps the outer cache.
func (c *Catalog) bindSubqueryCache() func() {
	gid := goroutineID()
	if _, ok := c.subqueryCaches.Load(gid); ok {
		return func() {}
	}
	c.subqueryCaches.Store(gid, &subqueryCache{results: map[*query.SelectStmt]*subqueryResult{}})
	return func() { c.subqueryCaches.Delete(gid) }
}

// lendSubqueryCache returns a function that gives the calling goroutine
// (a parallel worker) the current goroutine's subquery cache until the
// function it returns runs, so workers share the statement's cached
// results and IN list sets (EvalInList) instead of evaluating every IN
// list item for each row. A goroutine that has a cache keeps it.
func (c *Catalog) lendSubqueryCache() func() func() {
	clock := lendClock() // the statement clock goes along (catalog_clock.go)
	v, ok := c.subqueryCaches.Load(goroutineID())
	if !ok {
		return clock
	}
	return func() func() {
		releaseClock := clock()
		gid := goroutineID()
		if _, has := c.subqueryCaches.LoadOrStore(gid, v); has {
			return releaseClock
		}
		return func() {
			c.subqueryCaches.Delete(gid)
			releaseClock()
		}
	}
}

// bindReadOnlySubqueryCache is bindSubqueryCache for a SELECT call: its
// cache is marked read-only, which lets statement indexes serve it without
// a transaction (adhocIndexKeys). A nested call keeps the outer cache.
func (c *Catalog) bindReadOnlySubqueryCache() func() {
	gid := goroutineID()
	if _, ok := c.subqueryCaches.Load(gid); ok {
		return func() {}
	}
	c.subqueryCaches.Store(gid, &subqueryCache{results: map[*query.SelectStmt]*subqueryResult{}, readOnly: true})
	return func() { c.subqueryCaches.Delete(gid) }
}

// bindSelectSubqueryCache binds the cache of a Select call: read-only
// unless the statement locks rows (FOR UPDATE records reads, not writes,
// but stays conservative).
func (c *Catalog) bindSelectSubqueryCache(stmt *query.SelectStmt) func() {
	if isForUpdate(stmt) {
		return c.bindSubqueryCache()
	}
	release := c.bindReadOnlySubqueryCache()
	if stmt != nil && stmt.Limit != nil && len(stmt.GroupBy) == 0 && stmt.Having == nil && !stmt.Distinct {
		limited := true
		for _, col := range stmt.Columns {
			if exprHasAggregate(col) {
				limited = false
				break
			}
		}
		if v, ok := c.subqueryCaches.Load(goroutineID()); ok && limited {
			cache := v.(*subqueryCache)
			cache.mu.Lock()
			if len(cache.results) == 0 && len(cache.exists) == 0 {
				cache.limited = true // the cache this call bound
			}
			cache.mu.Unlock()
		}
	}
	return release
}

// runSubquery executes an expression subquery for the outer row (row,
// columns): resolved is q with the outer references substituted. When
// nothing was substituted the result is the same for every outer row and
// comes from the goroutine's cache after the first run.
func (c *Catalog) runSubquery(q, resolved *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	r, _, err := c.runSubqueryResult(q, resolved, args)
	if err != nil {
		return nil, nil, err
	}
	return r.cols, r.rows, nil
}

// runSubqueryResult is runSubquery returning the result itself and
// whether it is cached (shared by the statement's later evaluations).
func (c *Catalog) runSubqueryResult(q, resolved *query.SelectStmt, args []interface{}) (*subqueryResult, bool, error) {
	var cache *subqueryCache
	if !subqueryChanged(q, resolved) {
		if v, ok := c.subqueryCaches.Load(goroutineID()); ok {
			cache = v.(*subqueryCache)
			cache.mu.Lock()
			r, hit := cache.results[q]
			cache.mu.Unlock()
			if hit {
				return r, true, nil
			}
		}
	}
	cols, rows, err := c.selectLocked(resolved, args)
	if err != nil {
		return nil, false, err
	}
	r := &subqueryResult{cols: cols, rows: rows}
	if cache != nil {
		cache.mu.Lock()
		cache.results[q] = r
		cache.mu.Unlock()
	}
	return r, cache != nil, nil
}

// inValueSet indexes the first column of a cached IN subquery result, so
// `x IN (SELECT ...)` does not compare x with every value for every outer
// row (7 s for 50,000 outer rows against 25,000 values). It only narrows
// the candidates: each is confirmed with compareValues, so mixed types
// ('5' and 5) compare as before.
//
// A result of integers only (ids: `id IN (SELECT user_id ...)`) is held as
// a sorted slice of int64, which an int64 looked up searches directly
// (compareValues compares two int64 exactly); the keyed index is built
// from it only when another type is looked up. Keyed, a value took three
// key strings and map entries: 1M ids held 210 MB (a map of int64, 34 MB;
// the slice, 8 MB).
//
// The keyed index holds no key: a value's keys (inValueKeys) are hashed
// into entries of (hash, value position) sorted by hash, and a lookup
// confirms every value whose entry has the hash of one of its own keys,
// so a hash shared by unequal keys only adds a comparison. A map of the
// key strings held each text twice more ("s:" + the text, and the map's
// slice of values): c IN (SELECT c ...) of 500K CHAR(120) values kept
// 136 MB of keys and map for 73 MB of values.
type inValueSet struct {
	hasNull bool

	intsOnly bool    // every non-NULL value is an int64
	ints     []int64 // intsOnly: the values, sorted, without repeats
	keyed    sync.Once

	vals []interface{} // !intsOnly: the values, folded
	idx  []inKeyEntry  // the keyed index, by hash; positions in vals (ints)
}

// inKeyEntry files the value at pos under a key's hash.
type inKeyEntry struct {
	h   uint64
	pos uint32
}

// inKeySeed hashes value keys.
var inKeySeed = maphash.MakeSeed()

// newKeyedValueSet indexes vals (folded, non-NULL) by their keys.
func newKeyedValueSet(vals []interface{}, hasNull bool) *inValueSet {
	s := &inValueSet{vals: vals, hasNull: hasNull}
	s.index(len(vals), func(i int) interface{} { return vals[i] })
	return s
}

// index builds idx over n values, the i-th read by at.
func (s *inValueSet) index(n int, at func(int) interface{}) {
	idx := make([]inKeyEntry, 0, 2*n)
	for i := 0; i < n; i++ {
		for _, k := range inValueKeys(at(i)) {
			idx = append(idx, inKeyEntry{h: maphash.String(inKeySeed, k), pos: uint32(i)}) // #nosec G115 -- results past 4G rows are refused long before
		}
	}
	slices.SortFunc(idx, func(a, b inKeyEntry) int {
		if a.h != b.h {
			return cmp.Compare(a.h, b.h)
		}
		return cmp.Compare(a.pos, b.pos)
	})
	if cap(idx) > len(idx)+len(idx)/4+64 {
		idx = slices.Clip(slices.Clone(idx))
	}
	s.idx = idx
}

// at is the value at pos.
func (s *inValueSet) at(pos uint32) interface{} {
	if s.intsOnly {
		return s.ints[pos]
	}
	return s.vals[pos]
}

// minInValueSetRows is the result size from which IN builds a value set.
const minInValueSetRows = 32

func (r *subqueryResult) valueSet() *inValueSet {
	r.setOnce.Do(func() {
		r.set = newSubqueryValueSet(r.rows)
	})
	return r.set
}

func newSubqueryValueSet(rows [][]interface{}) *inValueSet {
	b := newInValues()
	for _, row := range rows {
		b.addRow(row, false)
	}
	b.done()
	return b.valueSet(foldNone)
}

// keyedIndex builds the keyed index of an integer set.
func (s *inValueSet) keyedIndex() {
	s.keyed.Do(func() {
		s.index(len(s.ints), func(i int) interface{} { return s.ints[i] })
	})
}

// contains reports whether some value equals v under compareValues.
func (s *inValueSet) contains(v interface{}) bool {
	if s.intsOnly {
		if i, ok := v.(int64); ok {
			_, hit := slices.BinarySearch(s.ints, i)
			return hit
		}
		s.keyedIndex()
	}
	for _, k := range inLookupKeys(v) {
		h := maphash.String(inKeySeed, k)
		i, _ := slices.BinarySearchFunc(s.idx, h, func(e inKeyEntry, h uint64) int { return cmp.Compare(e.h, h) })
		for ; i < len(s.idx) && s.idx[i].h == h; i++ {
			if predicateCompare(v, s.at(s.idx[i].pos)) == 0 {
				return true
			}
		}
	}
	return false
}

// inValueKeys lists the keys under which a value is kept so that every
// value compareValues/predicateCompare can find equal to it looks it up
// by one of its own keys (inLookupKeys): as a string (two strings), as a
// number (two numbers, including numeric strings), as its text (the
// fallback comparison: "v:" for other values, a string's "s:"), and, for
// strings that compare equal without being the same text, by what they
// share (stringEqualityKey).
//
// A non-numeric string equals a number as its leading number
// (predicateCompare: 'abc' is found by 0). It is kept under "t:" + that
// number, which only numbers look up: under the numbers' "n:" key, every
// string starting with a letter shared "n:0", and a string looked up and
// not found was compared with each of them (c IN (SELECT c ...) of 500K
// strings ran for over ten minutes).
func inValueKeys(v interface{}) []string { return valueKeys(v, false) }

// inLookupKeys lists the keys to look v up by among values kept under
// their inValueKeys.
func inLookupKeys(v interface{}) []string { return valueKeys(v, true) }

func valueKeys(v interface{}, lookup bool) []string {
	if b, ok := v.(bool); ok {
		v = int64(0)
		if b {
			v = int64(1)
		}
	}
	keys := make([]string, 0, 5)
	s, isStr := toString(v)
	if isStr {
		keys = append(keys, "s:"+s)
		if _, isNum := toFloat64(v); !isNum {
			if n, ok := toFloat64(quietArithmeticOperand(v)); ok {
				if n == 0 {
					n = 0 // -0
				}
				prefix := "t:" // found by numbers
				if lookup {
					prefix = "n:" // finds numbers
				}
				keys = append(keys, prefix+strconv.FormatFloat(n, 'g', -1, 64))
			}
		}
		if k := stringEqualityKey(s); k != "" {
			keys = append(keys, k)
		}
	}
	f, isNum := toFloat64(v)
	if b, isBytes := v.([]byte); isBytes && !isNum {
		// compareExact reads bytes as a number next to a DECIMAL.
		if x, err := strconv.ParseFloat(strings.TrimSpace(string(b)), 64); err == nil {
			f, isNum = x, true
		}
	}
	if isNum {
		if f == 0 {
			f = 0 // -0
		}
		n := strconv.FormatFloat(f, 'g', -1, 64)
		keys = append(keys, "n:"+n)
		if lookup && !isStr {
			keys = append(keys, "t:"+n) // non-numeric strings of this leading number
		}
	}
	// The text fallback: a string's text is its "s:" key, so a string is
	// kept under that one only (a second copy of every string held the
	// keys of c IN (SELECT c ...) twice), and other values look strings
	// up there too.
	if isStr && !lookup {
		return keys
	}
	t := valueToString(v)
	if !isStr && lookup {
		keys = append(keys, "s:"+t)
	}
	return append(keys, "v:"+t)
}

// stringEqualityKey is a key shared by the strings compareValues finds
// equal to s although their text differs: a date and a date-time at its
// midnight share the date (padDateAgainstDatetime), TIME texts their
// seconds (compareLongTimes). It is "" for other strings.
func stringEqualityKey(s string) string {
	if len(s) >= 10 && isDateText(s) && (len(s) == 10 || isDatetimeText(s)) {
		return "w:d" + s[:10]
	}
	if x, ok := timeTextSeconds(s); ok {
		if x == 0 {
			x = 0 // -0
		}
		return "w:t" + strconv.FormatFloat(x, 'g', -1, 64)
	}
	return ""
}

// subqueryChanged reports whether resolveOuterRefsInQueryWith substituted
// any outer reference into q (it copies only the expressions it changes).
func subqueryChanged(q, resolved *query.SelectStmt) bool {
	if q == resolved {
		return false
	}
	if resolved.Where != q.Where || resolved.Having != q.Having ||
		len(resolved.Columns) != len(q.Columns) || len(resolved.GroupBy) != len(q.GroupBy) ||
		len(resolved.OrderBy) != len(q.OrderBy) || len(resolved.Joins) != len(q.Joins) {
		return true
	}
	for i := range q.Columns {
		if resolved.Columns[i] != q.Columns[i] {
			return true
		}
	}
	for i := range q.GroupBy {
		if resolved.GroupBy[i] != q.GroupBy[i] {
			return true
		}
	}
	for i := range q.OrderBy {
		if resolved.OrderBy[i].Expr != q.OrderBy[i].Expr {
			return true
		}
	}
	for i := range q.Joins {
		if resolved.Joins[i].Condition != q.Joins[i].Condition {
			return true
		}
	}
	return false
}

// maxIndexedInSubqueryValues bounds the values of an IN subquery looked up
// one by one in an index.
const maxIndexedInSubqueryValues = 100000

// inSubqueryIndexKeys serves `col IN (SELECT ...)` through col's index or
// primary key when the subquery does not reference the outer table: it runs
// once (cached for the statement) and each value it returns is looked up.
// Without this the outer table was scanned and every row compared with the
// whole subquery result.
func (c *Catalog) inSubqueryIndexKeys(tableName, colName string, q *query.SelectStmt, args []interface{}) ([]string, bool, error) {
	table := c.tables[tableName]
	if table == nil || c.indexForColumn(tableName, colName) == "" {
		return nil, false, nil
	}
	probe := make([]interface{}, len(table.Columns))
	if subqueryChanged(q, c.resolveOuterRefsForSubquery(q, probe, table.Columns)) {
		return nil, false, nil // correlated
	}
	res, _, err := c.runInSubquery(q, q, args)
	if err != nil || res.cols != 1 || res.vals.n > maxIndexedInSubqueryValues {
		return nil, false, nil // the row evaluation reports errors
	}
	vals := make([]interface{}, 0, res.vals.n)
	res.vals.each(func(v interface{}) bool {
		vals = append(vals, v)
		return true
	})
	return c.indexLookupValues(tableName, colName, vals)
}

// rowInIndex finds the rows of a cached result whose key column can equal
// a value (inValueKeys); rows with NULL there match any value.
type rowInIndex struct {
	col      int // the column the rows are keyed by
	byKey    map[string][][]interface{}
	nullHead [][]interface{} // rows whose key column is NULL
}

// rowIndex keys the rows by the column with the most distinct values:
// keyed by the first, (o.shop, o.no) IN (SELECT shop, ord ...) compared
// each row with every row of its shop (1 s at 20,000 rows).
func (r *subqueryResult) rowIndex() *rowInIndex {
	r.rowIdxOnce.Do(func() {
		col, best := 0, -1
		if len(r.rows) > 0 {
			for c := range r.rows[0] {
				if n := distinctColumnValues(r.rows, c); n > best {
					col, best = c, n
				}
			}
		}
		idx := &rowInIndex{col: col, byKey: make(map[string][][]interface{}, len(r.rows))}
		for _, row := range r.rows {
			if len(row) <= col {
				continue
			}
			if row[col] == nil {
				idx.nullHead = append(idx.nullHead, row)
				continue
			}
			for _, k := range inValueKeys(row[col]) {
				idx.byKey[k] = append(idx.byKey[k], row)
			}
		}
		r.rowIdx = idx
	})
	return r.rowIdx
}

// candidates returns the rows that may equal a row whose key column is v
// (a row can be listed more than once).
func (idx *rowInIndex) candidates(v interface{}) [][]interface{} {
	out := idx.nullHead
	for _, k := range inLookupKeys(v) {
		out = append(out[:len(out):len(out)], idx.byKey[k]...)
	}
	return out
}

// EvalInList answers `x IN (constants)` from a value set built once per
// top-level catalog call (the goroutine's subquery cache), so each row is
// a hash lookup instead of evaluating and comparing every item (2,000
// items over 40,000 rows took 2.7 s). Items must be literals, NULL or
// placeholders; hex literals, whose comparisons depend on the other
// operand's type, are left to the item-by-item path, as is a call with no
// bound cache. Matches are confirmed with compareValues (inValueSet), so
// the result is EvalIn's.
func (ctx *EvalContext) EvalInList(e *query.InExpr, val interface{}) (interface{}, bool, error) {
	v, ok := ctx.Catalog.subqueryCaches.Load(goroutineID())
	if !ok {
		return nil, false, nil
	}
	cache := v.(*subqueryCache)
	cache.mu.Lock()
	ls := cache.inLists[e]
	cache.mu.Unlock()
	if ls == nil || !sameArgs(ls.args, ctx.Args) {
		ls = ctx.buildInListSet(e)
		if ls == nil {
			return nil, false, nil
		}
		cache.mu.Lock()
		if cache.inLists == nil {
			cache.inLists = map[*query.InExpr]*inListSet{}
		}
		cache.inLists[e] = ls
		cache.mu.Unlock()
	}
	if val == nil {
		return nil, true, nil // the list is not empty
	}
	val = ls.fold.fold(val)
	if ls.set.contains(val) {
		return !e.Not, true, nil
	}
	if ls.set.hasNull {
		return nil, true, nil
	}
	return e.Not, true, nil
}

// buildInListSet evaluates e's items into a value set, or returns nil when
// an item is not a constant this path serves.
func (ctx *EvalContext) buildInListSet(e *query.InExpr) *inListSet {
	fold := foldNone
	for _, item := range e.List {
		switch it := item.(type) {
		case *query.NumberLiteral, *query.NullLiteral, *query.BooleanLiteral, *query.PlaceholderExpr:
		case *query.StringLiteral:
			if it.Hex {
				return nil
			}
		default:
			return nil
		}
		if !fold.on() {
			fold = ctx.comparisonFoldKind(e.Expr, item)
		}
	}
	vals := make([]interface{}, 0, len(e.List))
	hasNull := false
	for _, item := range e.List {
		v, err := item.Evaluate(ctx)
		if err != nil {
			return nil // the item-by-item path reports it
		}
		if v == nil {
			hasNull = true
			continue
		}
		vals = append(vals, fold.fold(v))
	}
	set := newKeyedValueSet(vals, hasNull)
	ctx.Catalog.inListSetsBuilt.Add(1)
	return &inListSet{args: ctx.Args, fold: fold, set: set}
}

// sameArgs reports whether a and b are the same argument slice.
func sameArgs(a, b []interface{}) bool {
	if len(a) != len(b) {
		return false
	}
	return len(a) == 0 || &a[0] == &b[0]
}
