package catalog

import (
	"runtime"
	"strings"

	"sync/atomic"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Statement-level read consistency. A commit applies its rows one at a
// time and a SELECT scans without the catalog lock, so a SELECT could see
// part of a commit (SUM over accounts whose total never changes returned
// wrong totals). Writers mark the tables they are applying to (applyGuard:
// active while applying, version bumped when done); a reader notes the
// versions of the tables it reads, runs, and runs again when one moved or
// was being applied to. After a few tries it runs with writes excluded
// (forUpdateMu held exclusively, which commits and DML statements hold
// shared), so it always ends with a result no commit was applied during.

type applyGuard struct {
	active  atomic.Int64
	version atomic.Uint64
	// commits counts committed transactions that wrote the table
	// (catalog_fk_commit.go).
	commits atomic.Uint64
	// readers counts atomic table copies in progress
	// (catalog_atomic_scan.go); applies wait for them to end.
	readers atomic.Int64
}

// applyGuardFor returns the guard of a lower-case logical table name.
func (c *Catalog) applyGuardFor(table string) *applyGuard {
	if g, ok := c.applyGuards.Load(table); ok {
		return g.(*applyGuard)
	}
	g, _ := c.applyGuards.LoadOrStore(table, &applyGuard{})
	return g.(*applyGuard)
}

// beginApply marks tables (tree or table names) as being written; the
// returned function ends it. Writes that are not tied to known tables (a
// direct autocommit statement may cascade anywhere) use the "" guard,
// which every reader checks.
func (c *Catalog) beginApply(trees []string) func() {
	seen := make(map[string]bool, len(trees))
	var guards []*applyGuard
	for _, t := range trees {
		name := strings.ToLower(logicalTreeName(t))
		if seen[name] {
			continue
		}
		seen[name] = true
		g := c.applyGuardFor(name)
		g.active.Add(1)
		guards = append(guards, g)
	}
	// A copy that started before the mark finishes first; none starts
	// after it.
	for _, g := range guards {
		g.waitForReaders()
	}
	return func() {
		for _, g := range guards {
			g.version.Add(1)
			g.active.Add(-1)
		}
	}
}

// beginApplyPending marks the trees of ts's pending writes.
func (c *Catalog) beginApplyPending(ts *catalogTxnState) func() {
	return c.beginApply(ts.writtenTreeNames())
}

// ReadTables returns the lower-case base tables stmt reads (views
// expanded), plus "" for direct writes (see beginApply).
func (c *Catalog) ReadTables(stmt query.Statement) []string {
	names := singleTableRead(stmt)
	if names == nil {
		names = query.TablesReadBy(stmt)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 1, len(names)+1)
	seen := map[string]bool{"": true}
	var add func(name string, depth int)
	add = func(name string, depth int) {
		key := strings.ToLower(name)
		if seen[key] || depth > 16 {
			return
		}
		seen[key] = true
		if view, ok := c.viewNamed(name); ok {
			for _, t := range query.ExtractTablesFromQuery(view) {
				add(t, depth+1)
			}
			return
		}
		out = append(out, key)
	}
	for _, t := range names {
		add(t, 0)
	}
	return out
}

// singleTableRead returns the table of a SELECT reading one named table
// without joins or subqueries (the common shape, cheaper than walking the
// statement with TablesReadBy), or nil.
func singleTableRead(stmt query.Statement) []string {
	s, ok := stmt.(*query.SelectStmt)
	if !ok || s.From == nil || s.From.Name == "" || len(s.Joins) > 0 ||
		s.From.Subquery != nil || s.From.SubqueryStmt != nil || s.From.JoinGroup != nil || s.From.JSONTable != nil ||
		hasSubqueries(s) {
		return nil
	}
	return []string{s.From.Name}
}

// ReadVersions returns the versions of tables once none is being written,
// or false when one stays busy (the caller retries).
func (c *Catalog) ReadVersions(tables []string) ([]uint64, bool) {
	versions := make([]uint64, len(tables))
	for spin := 0; spin < 200; spin++ {
		busy := false
		for i, t := range tables {
			g := c.applyGuardFor(t)
			versions[i] = g.version.Load()
			if g.active.Load() != 0 {
				busy = true
				break
			}
		}
		if !busy {
			return versions, true
		}
		if spin < 50 {
			runtime.Gosched()
		} else {
			time.Sleep(20 * time.Microsecond)
		}
	}
	return nil, false
}

// ReadVersionsUnchanged reports whether no write to tables was applied
// since ReadVersions returned versions.
func (c *Catalog) ReadVersionsUnchanged(tables []string, versions []uint64) bool {
	for i, t := range tables {
		g := c.applyGuardFor(t)
		if g.active.Load() != 0 || g.version.Load() != versions[i] {
			return false
		}
	}
	return true
}

// WithWritesExcluded runs fn while no commit is applied and no DML
// statement runs (forUpdateMu held exclusively), once no DDL marks one of
// tables (ReadTables: the tables fn reads; "" stands for none).
func (c *Catalog) WithWritesExcluded(tables []string, fn func() error) error {
	defer c.lockForUpdateExclusive(touchedTables{tables: tables})()
	return fn()
}
