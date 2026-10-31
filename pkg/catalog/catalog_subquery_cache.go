package catalog

import (
	"strconv"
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
// scan run on other goroutines and execute the subquery themselves.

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
type inValueSet struct {
	byKey   map[string][]interface{}
	hasNull bool
}

// minInValueSetRows is the result size from which IN builds a value set.
const minInValueSetRows = 32

func (r *subqueryResult) valueSet() *inValueSet {
	r.setOnce.Do(func() {
		s := &inValueSet{byKey: make(map[string][]interface{}, len(r.rows))}
		for _, row := range r.rows {
			if len(row) == 0 {
				continue
			}
			v := row[0]
			if v == nil {
				s.hasNull = true
				continue
			}
			for _, k := range inValueKeys(v) {
				s.byKey[k] = append(s.byKey[k], v)
			}
		}
		r.set = s
	})
	return r.set
}

// contains reports whether some value equals v under compareValues.
func (s *inValueSet) contains(v interface{}) bool {
	for _, k := range inValueKeys(v) {
		for _, cand := range s.byKey[k] {
			if compareValues(v, cand) == 0 {
				return true
			}
		}
	}
	return false
}

// inValueKeys lists the keys under which compareValues can find v equal
// to another value: as a string (two strings), as a number (two numbers,
// including numeric strings) and as its text (the fallback comparison).
func inValueKeys(v interface{}) []string {
	if b, ok := v.(bool); ok {
		v = int64(0)
		if b {
			v = int64(1)
		}
	}
	keys := make([]string, 0, 3)
	if s, ok := toString(v); ok {
		keys = append(keys, "s:"+s)
	}
	if f, ok := toFloat64(v); ok {
		if f == 0 {
			f = 0 // -0
		}
		keys = append(keys, "n:"+strconv.FormatFloat(f, 'g', -1, 64))
	}
	return append(keys, "v:"+valueToString(v))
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
	cols, rows, err := c.runSubquery(q, q, args)
	if err != nil || len(cols) != 1 || len(rows) > maxIndexedInSubqueryValues {
		return nil, false, nil // the row evaluation reports errors
	}
	vals := make([]interface{}, 0, len(rows))
	for _, r := range rows {
		if len(r) > 0 && r[0] != nil {
			vals = append(vals, r[0])
		}
	}
	return c.indexLookupValues(tableName, colName, vals)
}

// rowInIndex finds the rows of a cached result whose first column can equal
// a value (inValueKeys); rows with NULL there match any value.
type rowInIndex struct {
	byKey    map[string][][]interface{}
	nullHead [][]interface{}
}

func (r *subqueryResult) rowIndex() *rowInIndex {
	r.rowIdxOnce.Do(func() {
		idx := &rowInIndex{byKey: make(map[string][][]interface{}, len(r.rows))}
		for _, row := range r.rows {
			if len(row) == 0 {
				continue
			}
			if row[0] == nil {
				idx.nullHead = append(idx.nullHead, row)
				continue
			}
			for _, k := range inValueKeys(row[0]) {
				idx.byKey[k] = append(idx.byKey[k], row)
			}
		}
		r.rowIdx = idx
	})
	return r.rowIdx
}

// candidates returns the rows that may equal a row starting with v (a row
// can be listed more than once).
func (idx *rowInIndex) candidates(v interface{}) [][]interface{} {
	out := idx.nullHead
	for _, k := range inValueKeys(v) {
		out = append(out[:len(out):len(out)], idx.byKey[k]...)
	}
	return out
}
