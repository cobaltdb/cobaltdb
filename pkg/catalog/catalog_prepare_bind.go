package catalog

import (
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// CheckPreparedSelect binds the names of a SELECT for SQL-level PREPARE
// (#61) without running it: MySQL refuses an unknown column (1054) and a
// name two sources share (1052) when the statement is prepared, before
// EXECUTE and with empty tables. It runs the schema-only bind checks the
// SELECT path starts with (checkNestedOuterAmbiguity: USING/NATURAL merged
// names, window partitions, windows of nested queries) and reports whether
// the statement may also be probed with LIMIT 0, as COM_STMT_PREPARE's
// probe does, to bind its other names: only when the probe can read and
// materialize nothing, i.e. a SELECT with a FROM clause of base tables
// only (no views, derived tables, CTEs, join groups, JSON_TABLE, LATERAL,
// foreign or schema-qualified tables), no nested query, no MATCH (its
// relevance statistics run a nested SELECT), no user variable assignment,
// and no locking, INTO, OUTFILE or AS OF clause.
func (c *Catalog) CheckPreparedSelect(stmt *query.SelectStmt) (probe bool, err error) {
	if stmt == nil {
		return false, nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if err := c.checkNestedOuterAmbiguity(stmt); err != nil {
		return false, err
	}
	return c.preparedSelectProbeSafeLocked(stmt), nil
}

func (c *Catalog) preparedSelectProbeSafeLocked(stmt *query.SelectStmt) bool {
	if stmt.From == nil || stmt.Locking != nil || stmt.Outfile != nil || len(stmt.Into) > 0 || stmt.AsOf != nil ||
		stmt.CalcFoundRows { // FOUND_ROWS() reruns the SELECT without LIMIT
		return false
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		if j == nil {
			return false
		}
		refs = append(refs, j.Table)
	}
	for _, ref := range refs {
		if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil ||
			ref.JSONTable != nil || ref.Lateral || ref.Name == "" || strings.Contains(ref.Name, ".") {
			return false
		}
		if _, isView := c.viewNamed(ref.Name); isView {
			return false
		}
		if _, isForeign := c.foreignTables[ref.Name]; isForeign {
			return false
		}
		t, ok := c.tables[ref.Name]
		if !ok || t == nil || t.Type == "foreign" {
			return false
		}
	}
	if hasNestedQueries(stmt) {
		return false
	}
	return !selectHasProbeUnsafeNode(stmt)
}

// selectHasProbeUnsafeNode reports whether stmt's expressions hold a node a
// LIMIT 0 probe would still evaluate with effects: a nested query in any
// position, MATCH (prepareFullTextStats reads rows) or a user variable
// assignment. It walks the query package's AST types only.
func selectHasProbeUnsafeNode(stmt *query.SelectStmt) bool {
	queryPkg := reflect.TypeFor[query.SelectStmt]().PkgPath()
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value, top bool) bool
	walk = func(v reflect.Value, top bool) bool {
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return false
			}
			return walk(v.Elem(), false)
		case reflect.Pointer:
			if v.IsNil() {
				return false
			}
			if v.Type().Elem().PkgPath() != queryPkg {
				return false
			}
			if seen[v.Pointer()] {
				return false
			}
			seen[v.Pointer()] = true
			if !top {
				switch v.Interface().(type) {
				case *query.MatchExpr, *query.UserVarAssign, *query.SubqueryExpr, *query.ExistsExpr, *query.SelectStmt:
					return true
				}
			}
			return walk(v.Elem(), false)
		case reflect.Struct:
			if v.Type().PkgPath() != queryPkg {
				return false
			}
			for i := 0; i < v.NumField(); i++ {
				if !v.Type().Field(i).IsExported() {
					continue
				}
				if walk(v.Field(i), false) {
					return true
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				if walk(v.Index(i), false) {
					return true
				}
			}
		}
		return false
	}
	return walk(reflect.ValueOf(stmt), true)
}

// ErrPrepareProbeSourceChanged refuses a PREPARE probe whose statement,
// when it reaches the catalog, is no longer one CheckPreparedSelect allows
// (a DDL replaced a base table by a view between the two, or a rewrite
// added a nested query or dropped LIMIT 0): nothing was resolved or read.
var ErrPrepareProbeSourceChanged = errors.New("prepare probe: the statement's sources changed")

// prepareProbes marks the goroutines running a PREPARE probe, keyed by
// catalog and goroutine.
var prepareProbes sync.Map

// activePrepareProbes counts bound probes, so other SELECTs skip the
// goroutine lookup.
var activePrepareProbes atomic.Int64

// prepareProbeRefusalCount counts refused probes (tests).
var prepareProbeRefusalCount atomic.Int64

// PrepareProbeRefusals is the number of PREPARE probes the catalog refused.
func PrepareProbeRefusals() int64 { return prepareProbeRefusalCount.Load() }

type prepareProbeKey struct {
	c   *Catalog
	gid int64
}

// BindPrepareProbe marks the calling goroutine's next SELECTs as PREPARE's
// LIMIT 0 probe until the returned function runs: the catalog checks again,
// under c.mu and before resolving any source, that the statement is still
// a LIMIT 0 SELECT over base tables only (prepareProbeRefused), since
// CheckPreparedSelect released the lock before the probe took it.
func (c *Catalog) BindPrepareProbe() func() {
	key := prepareProbeKey{c, goroutineID()}
	prepareProbes.Store(key, struct{}{})
	activePrepareProbes.Add(1)
	return func() {
		prepareProbes.Delete(key)
		activePrepareProbes.Add(-1)
	}
}

// prepareProbeRefused reports, for a SELECT entering the catalog with c.mu
// held, whether it is a bound PREPARE probe that may no longer run.
func (c *Catalog) prepareProbeRefused(stmt *query.SelectStmt) bool {
	if activePrepareProbes.Load() == 0 {
		return false
	}
	if _, bound := prepareProbes.Load(prepareProbeKey{c, goroutineID()}); !bound {
		return false
	}
	if stmt == nil {
		prepareProbeRefusalCount.Add(1)
		return true
	}
	limit, ok := stmt.Limit.(*query.NumberLiteral)
	if ok && limit.Value == 0 && stmt.Offset == nil && c.preparedSelectProbeSafeLocked(stmt) {
		return false
	}
	prepareProbeRefusalCount.Add(1)
	return true
}
