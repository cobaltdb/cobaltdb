package catalog

// Per-query CTE/derived-table result storage.
//
// Plain SELECT statements execute under cat.mu.RLock, so multiple queries run
// concurrently. Some execution paths (derived table + JOIN, complex view +
// JOIN, materialized-view resolution) need to materialize an intermediate
// result set and make it visible to the JOIN/aggregate helpers that resolve
// table references by name. Historically these wrote into the shared
// cat.cteResults map, which (a) is a data race under RLock (fatal "concurrent
// map writes") and (b) leaks one query's results into another query using the
// same alias.
//
// Instead, per-query results are stored in a goroutine-keyed overlay
// (query execution is synchronous within one goroutine; the parallel scan
// workers never resolve table references: they run only for statements
// without subqueries). Readers consult the per-query overlay first via
// lookupCTEResult, then the shared cat.cteResults map, which nothing writes
// any more (WITH queries keep their results here too, executeCTELocked).

import (
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// cteOverlayStore holds per-goroutine CTE/derived-table overlays.
// The zero value is ready to use, so directly-constructed Catalogs work.
type cteOverlayStore struct {
	m sync.Map // goroutine ID (int64) -> map[string]*cteResultSet
}

// lookupCTEResult resolves a CTE/derived-table/materialized-view result by
// name, consulting the current goroutine's per-query overlay first and the
// shared cteResults map second.
func (c *Catalog) lookupCTEResult(name string) (*cteResultSet, bool) {
	key := toLowerFast(name)
	if v, ok := c.localCTE.m.Load(goroutineID()); ok {
		if rs, ok2 := v.(map[string]*cteResultSet)[key]; ok2 {
			return rs, true
		}
	}
	if c.cteResults != nil {
		if rs, ok := c.cteResults[key]; ok {
			return rs, true
		}
	}
	return nil, false
}

// setLocalCTEResult registers a per-query result set under the given name for
// the current goroutine and returns a cleanup function that MUST be called
// (typically deferred) when the query finishes. The cleanup restores any
// previously shadowed entry, so nested scopes reusing an alias are safe.
func (c *Catalog) setLocalCTEResult(name string, rs *cteResultSet) func() {
	gid := goroutineID()
	var overlay map[string]*cteResultSet
	if v, ok := c.localCTE.m.Load(gid); ok {
		overlay = v.(map[string]*cteResultSet)
	} else {
		overlay = make(map[string]*cteResultSet, 2)
		c.localCTE.m.Store(gid, overlay)
	}
	key := toLowerFast(name)
	prev, had := overlay[key]
	overlay[key] = rs
	return func() {
		if had {
			overlay[key] = prev
			return
		}
		delete(overlay, key)
		if len(overlay) == 0 {
			c.localCTE.m.Delete(gid)
		}
	}
}

// hideLocalCTEResult removes the current goroutine's per-query result set
// of the given name, if any, and returns a function putting it back (a
// nested WITH defining the name shadows it).
func (c *Catalog) hideLocalCTEResult(name string) func() {
	gid := goroutineID()
	v, ok := c.localCTE.m.Load(gid)
	if !ok {
		return func() {}
	}
	overlay := v.(map[string]*cteResultSet)
	prev, had := overlay[name]
	if !had {
		return func() {}
	}
	delete(overlay, name)
	return func() {
		// A nested cleanup that emptied the map dropped it: store it again.
		if cur, ok := c.localCTE.m.Load(gid); ok {
			cur.(map[string]*cteResultSet)[name] = prev
			return
		}
		overlay[name] = prev
		c.localCTE.m.Store(gid, overlay)
	}
}

// Per-statement views: a WITH query's CTEs that the main query inlines are
// registered as views of their names. They used to go into c.views, so
// every WITH query held c.mu exclusively and stalled every other statement
// for its whole run (a one-second report blocked point reads and writes
// for that second). They are now kept per goroutine, like the results
// above: name lookups (viewNamed, getViewLocked) see them first, while
// code listing the database's views (SHOW, information_schema, Save)
// reads c.views and never sees a statement's CTEs.

// viewOverlayStore holds per-goroutine view overlays; a nil query hides a
// view of that name (a nested WITH's CTE shadowing it).
type viewOverlayStore struct {
	m      sync.Map // goroutine ID (int64) -> map[string]*query.SelectStmt
	active atomic.Int64
}

// viewNamed returns the view a statement on this goroutine sees under
// name: its own CTE views first, then the database's.
func (c *Catalog) viewNamed(name string) (*query.SelectStmt, bool) {
	if c.localViews.active.Load() > 0 {
		if v, ok := c.localViews.m.Load(goroutineID()); ok {
			if q, ok := v.(map[string]*query.SelectStmt)[name]; ok {
				return q, q != nil
			}
		}
	}
	q, ok := c.views[name]
	return q, ok
}

// viewOf is viewNamed's query alone (nil when there is none).
func (c *Catalog) viewOf(name string) *query.SelectStmt {
	q, _ := c.viewNamed(name)
	return q
}

func (c *Catalog) localViewMap(gid int64, create bool) map[string]*query.SelectStmt {
	if v, ok := c.localViews.m.Load(gid); ok {
		return v.(map[string]*query.SelectStmt)
	}
	if !create {
		return nil
	}
	m := make(map[string]*query.SelectStmt, 2)
	c.localViews.m.Store(gid, m)
	c.localViews.active.Add(1)
	return m
}

// setLocalView registers q (nil: no view) under name for the current
// goroutine and returns the function putting back what it replaced.
func (c *Catalog) setLocalView(name string, q *query.SelectStmt) func() {
	gid := goroutineID()
	m := c.localViewMap(gid, true)
	prev, had := m[name]
	m[name] = q
	return func() {
		m := c.localViewMap(gid, true)
		if had {
			m[name] = prev
			return
		}
		delete(m, name)
		if len(m) == 0 {
			c.localViews.m.Delete(gid)
			c.localViews.active.Add(-1)
		}
	}
}

// saveLocalCTEResult returns the function putting the current goroutine's
// result set of name (or its absence) back as it is now; the WITH query
// then replaces it freely with putLocalCTEResult (a recursive CTE's
// working set changes every iteration).
func (c *Catalog) saveLocalCTEResult(name string) func() {
	gid := goroutineID()
	key := toLowerFast(name)
	var prev *cteResultSet
	had := false
	if v, ok := c.localCTE.m.Load(gid); ok {
		prev, had = v.(map[string]*cteResultSet)[key]
	}
	return func() {
		v, ok := c.localCTE.m.Load(gid)
		if !ok {
			if !had {
				return
			}
			v = make(map[string]*cteResultSet, 2)
			c.localCTE.m.Store(gid, v)
		}
		m := v.(map[string]*cteResultSet)
		if had {
			m[key] = prev
			return
		}
		delete(m, key)
		if len(m) == 0 {
			c.localCTE.m.Delete(gid)
		}
	}
}

// putLocalCTEResult sets the current goroutine's result set of name; the
// caller restores the previous one (saveLocalCTEResult).
func (c *Catalog) putLocalCTEResult(name string, rs *cteResultSet) {
	gid := goroutineID()
	v, ok := c.localCTE.m.Load(gid)
	if !ok {
		v = make(map[string]*cteResultSet, 2)
		c.localCTE.m.Store(gid, v)
	}
	v.(map[string]*cteResultSet)[toLowerFast(name)] = rs
}
