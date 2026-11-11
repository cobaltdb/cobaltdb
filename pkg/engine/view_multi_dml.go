package engine

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Multi-table UPDATE and DELETE through views (MySQL): a view a
// multi-table statement writes (a SET target, a DELETE target) is replaced
// by its base table, named by the view's name or alias, so the join, the
// SET values and the WHERE read its rows as the view shows them: view
// columns become base columns or the view's expressions, and the view's
// WHERE is ANDed into the statement's. Views the statement only reads are
// left to the join, which reads them like any view. Such statements failed
// with "unknown table" errors.

// viewRefSlot is one table reference of a statement: its name and alias.
type viewRefSlot struct {
	name, alias *string
}

func (s viewRefSlot) qualifier() string {
	if *s.alias != "" {
		return *s.alias
	}
	return *s.name
}

// rewriteMultiTableViewUpdate rewrites a multi-table UPDATE whose SET
// targets include a view.
func (db *DB) rewriteMultiTableViewUpdate(s *query.UpdateStmt) (query.Statement, error) {
	mainQ := s.Alias
	if mainQ == "" {
		mainQ = s.Table
	}
	targets := map[string]bool{}
	for _, set := range s.Set {
		q := set.Table
		if q == "" {
			q = mainQ
		}
		targets[strings.ToLower(q)] = true
	}
	if !db.anyTargetIsView(s, targets) {
		return s, nil
	}
	cp := query.CloneStatement(s).(*query.UpdateStmt)
	slots := []viewRefSlot{{&cp.Table, &cp.Alias}}
	for _, j := range cp.Joins {
		if j.Table != nil && j.Table.Subquery == nil && j.Table.SubqueryStmt == nil && j.Table.JoinGroup == nil {
			slots = append(slots, viewRefSlot{&j.Table.Name, &j.Table.Alias})
		}
	}
	for _, slot := range slots {
		q := slot.qualifier()
		if !targets[strings.ToLower(q)] {
			continue
		}
		t, isView, err := db.resolveViewTarget(*slot.name, "UPDATE")
		if err != nil {
			return nil, err
		}
		if !isView {
			continue
		}
		tt := requalifiedViewTarget(t, q)
		for _, set := range cp.Set {
			if !strings.EqualFold(set.Table, q) && (set.Table != "" || !strings.EqualFold(q, mainQ)) {
				continue
			}
			base, ok := tt.baseColumn(set.Column)
			if !ok {
				return nil, fmt.Errorf("Unknown column '%s' in 'field list'", set.Column) //nolint:staticcheck // MySQL's message (1054)
			}
			if base == "" {
				return nil, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
			}
			set.Column = base
		}
		for _, set := range cp.Set {
			set.Value = rewriteViewColumns(set.Value, tt, []string{q})
		}
		for _, j := range cp.Joins {
			j.Condition = rewriteViewColumns(j.Condition, tt, []string{q})
		}
		cp.Where = andExprs(tt.where, rewriteViewColumns(cp.Where, tt, []string{q}))
		*slot.name, *slot.alias = t.table, q
	}
	return cp, nil
}

// rewriteMultiTableViewDelete rewrites a multi-table DELETE whose targets
// include a view.
func (db *DB) rewriteMultiTableViewDelete(s *query.DeleteStmt) (query.Statement, error) {
	targets := map[string]bool{}
	if !s.KeepFrom {
		q := s.Alias
		if q == "" {
			q = s.Table
		}
		targets[strings.ToLower(q)] = true
	}
	for _, t := range s.ExtraTargets {
		targets[strings.ToLower(t)] = true
	}
	cp := query.CloneStatement(s).(*query.DeleteStmt)
	slots := []viewRefSlot{{&cp.Table, &cp.Alias}}
	for _, ref := range cp.Using {
		if ref != nil && ref.Subquery == nil && ref.SubqueryStmt == nil && ref.JoinGroup == nil {
			slots = append(slots, viewRefSlot{&ref.Name, &ref.Alias})
		}
	}
	changed := false
	for _, slot := range slots {
		q := slot.qualifier()
		if !targets[strings.ToLower(q)] {
			continue
		}
		t, isView, err := db.resolveViewTarget(*slot.name, "DELETE")
		if err != nil {
			return nil, err
		}
		if !isView {
			continue
		}
		tt := requalifiedViewTarget(t, q)
		for _, j := range cp.Joins {
			j.Condition = rewriteViewColumns(j.Condition, tt, []string{q})
		}
		cp.Where = andExprs(tt.where, rewriteViewColumns(cp.Where, tt, []string{q}))
		*slot.name, *slot.alias = t.table, q
		changed = true
	}
	if !changed {
		return s, nil
	}
	return cp, nil
}

// anyTargetIsView reports whether a table the UPDATE writes is a view.
func (db *DB) anyTargetIsView(s *query.UpdateStmt, targets map[string]bool) bool {
	check := func(name, alias string) bool {
		q := alias
		if q == "" {
			q = name
		}
		if !targets[strings.ToLower(q)] {
			return false
		}
		if _, isTable := db.catalog.ColumnExists(name, ""); isTable {
			return false
		}
		v, err := db.catalog.GetView(name)
		return err == nil && v != nil
	}
	if check(s.Table, s.Alias) {
		return true
	}
	for _, j := range s.Joins {
		if j.Table != nil && check(j.Table.Name, j.Table.Alias) {
			return true
		}
	}
	return false
}

// requalifiedViewTarget is t with its base table named q: the view's
// WHERE and computed columns read the base columns qualified by q, and
// rewritten references are qualified by q.
func requalifiedViewTarget(t *viewTarget, q string) *viewTarget {
	tt := *t
	names := []string{t.table, t.alias}
	tt.alias = q
	tt.where = requalifyColumns(t.where, names, q)
	tt.exprs = make(map[string]query.Expression, len(t.exprs))
	for k, e := range t.exprs {
		tt.exprs[k] = requalifyColumns(e, names, q)
	}
	return &tt
}

// requalifyColumns returns a copy of e with column references that are
// unqualified or qualified by one of names qualified by q instead.
func requalifyColumns(e query.Expression, names []string, q string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		qualifier, column := columnRefParts(v.Interface().(query.Expression))
		if column == "" || !v.CanSet() {
			return false
		}
		if qualifier != "" {
			matched := false
			for _, n := range names {
				if n != "" && strings.EqualFold(n, qualifier) {
					matched = true
				}
			}
			if !matched {
				return true
			}
		}
		var ref query.Expression = &query.QualifiedIdentifier{Table: q, Column: column}
		v.Set(reflect.ValueOf(&ref).Elem())
		return true
	})
	return holder.E
}
