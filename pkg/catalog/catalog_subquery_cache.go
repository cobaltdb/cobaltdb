package catalog

import (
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
}

type subqueryCache struct {
	mu      sync.Mutex
	results map[*query.SelectStmt]subqueryResult
}

// bindSubqueryCache gives the calling goroutine a subquery cache until the
// returned function runs; a nested call keeps the outer cache.
func (c *Catalog) bindSubqueryCache() func() {
	gid := goroutineID()
	if _, ok := c.subqueryCaches.Load(gid); ok {
		return func() {}
	}
	c.subqueryCaches.Store(gid, &subqueryCache{results: map[*query.SelectStmt]subqueryResult{}})
	return func() { c.subqueryCaches.Delete(gid) }
}

// runSubquery executes an expression subquery for the outer row (row,
// columns): resolved is q with the outer references substituted. When
// nothing was substituted the result is the same for every outer row and
// comes from the goroutine's cache after the first run.
func (c *Catalog) runSubquery(q, resolved *query.SelectStmt, args []interface{}) ([]string, [][]interface{}, error) {
	var cache *subqueryCache
	if !subqueryChanged(q, resolved) {
		if v, ok := c.subqueryCaches.Load(goroutineID()); ok {
			cache = v.(*subqueryCache)
			cache.mu.Lock()
			r, hit := cache.results[q]
			cache.mu.Unlock()
			if hit {
				return r.cols, r.rows, nil
			}
		}
	}
	cols, rows, err := c.selectLocked(resolved, args)
	if err == nil && cache != nil {
		cache.mu.Lock()
		cache.results[q] = subqueryResult{cols, rows}
		cache.mu.Unlock()
	}
	return cols, rows, err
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
