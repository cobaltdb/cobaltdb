package engine

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Updatable views. MySQL writes through a view whose rows map one to one to
// rows of a single base table: INSERT, UPDATE and DELETE naming such a view
// run against the base table, with the view's columns mapped to the base
// columns they select and the view's WHERE added, so only rows the view
// shows are changed. A view qualifies when it reads one base table (or
// another such view) without joins, grouping, aggregates, DISTINCT, LIMIT
// or set operations. Writing a column that is an expression in the view
// fails (MySQL's 1348), as does any write through a view that does not
// qualify (1288 / 1471). Such statements used to fail with "Table ...
// doesn't exist".

// viewTarget is the base table a write through a view reaches.
type viewTarget struct {
	table string
	alias string
	where query.Expression
	// columns maps a view column (lower case) to its base column, or to ""
	// when the view computes it; exprs holds those computations, over the
	// base table.
	columns map[string]string
	exprs   map[string]query.Expression
	order   []string // the view's columns in order
}

// resolveViewTarget follows a chain of updatable views from name to its
// base table. ok is false when name is a table or no view.
func (db *DB) resolveViewTarget(name, verb string) (*viewTarget, bool, error) {
	if _, err := db.catalog.GetTable(name); err == nil {
		return nil, false, nil
	}
	view, err := db.catalog.GetView(name)
	if err != nil || view == nil {
		return nil, false, nil //nolint:nilerr // no view: the statement reports the missing table
	}
	var target *viewTarget
	for depth := 0; ; depth++ {
		if depth > 32 {
			return nil, true, fmt.Errorf("The target table %s of the %s is not updatable", name, verb) //nolint:staticcheck // MySQL's message (1288)
		}
		if db.catalog.ViewIsTemptable(name) {
			// ALGORITHM=TEMPTABLE views are never written through (1288).
			return nil, true, fmt.Errorf("The target table %s of the %s is not updatable", name, verb) //nolint:staticcheck // MySQL's message (1288)
		}
		step, err := viewStep(name, verb, view)
		if err != nil {
			return nil, true, err
		}
		if target == nil {
			target = step
		} else {
			// The outer view's columns read this view's columns; a star
			// of the outer view stands for the inner view's columns.
			innerName := target.table
			if len(target.order) == 1 && target.order[0] == "*" {
				target.order, target.columns, target.exprs = step.order, step.columns, step.exprs
			} else {
				for col, e := range target.exprs {
					target.exprs[col] = rewriteViewColumns(e, step, []string{innerName})
				}
				for col, inner := range target.columns {
					if inner == "" {
						continue
					}
					base, _ := step.baseColumn(inner)
					target.columns[col] = base
					if base == "" {
						target.exprs[col] = step.exprs[strings.ToLower(inner)]
					}
				}
			}
			target.where = andExprs(step.where, rewriteViewColumns(target.where, step, []string{innerName, target.alias}))
			target.table, target.alias = step.table, step.alias
		}
		if _, err := db.catalog.GetTable(target.table); err == nil {
			if len(target.order) == 0 || (len(target.order) == 1 && target.order[0] == "*") {
				def, _ := db.catalog.GetTable(target.table)
				target.order = target.order[:0]
				for _, c := range def.Columns {
					if c.Hidden || c.Invisible {
						continue
					}
					lc := strings.ToLower(c.Name)
					target.order = append(target.order, lc)
					target.columns[lc] = c.Name
				}
			}
			return target, true, nil
		}
		next, err := db.catalog.GetView(target.table)
		if err != nil || next == nil {
			return nil, true, fmt.Errorf("table '%s' not found", target.table)
		}
		name, view = target.table, next
	}
}

// viewStep maps one view onto the table or view it reads.
func viewStep(name, verb string, view *query.SelectStmt) (*viewTarget, error) {
	notUpdatable := fmt.Errorf("The target table %s of the %s is not updatable", name, verb) //nolint:staticcheck // MySQL's message (1288)
	from := view.From
	if from == nil || from.Name == "" || from.Subquery != nil || from.SubqueryStmt != nil || from.JoinGroup != nil ||
		from.JSONTable != nil || len(view.Joins) > 0 || len(view.GroupBy) > 0 || view.Having != nil ||
		view.Distinct || view.Limit != nil || view.Offset != nil || len(view.Columns) == 0 {
		return nil, notUpdatable
	}
	t := &viewTarget{table: from.Name, alias: from.Alias, where: view.Where, columns: map[string]string{}, exprs: map[string]query.Expression{}}
	for _, item := range view.Columns {
		expr, alias := item, ""
		if a, ok := item.(*query.AliasExpr); ok {
			expr, alias = a.Expr, a.Alias
		}
		if hasAggregateCall(expr) {
			return nil, notUpdatable
		}
		if star, ok := expr.(*query.StarExpr); ok {
			if alias != "" || (star.Table != "" && !strings.EqualFold(star.Table, from.Name) && !strings.EqualFold(star.Table, from.Alias)) {
				return nil, notUpdatable
			}
			t.order = append(t.order, "*")
			continue
		}
		base := ""
		switch c := expr.(type) {
		case *query.Identifier:
			base = c.Name
		case *query.QualifiedIdentifier:
			base = c.Column
		}
		name := alias
		if name == "" {
			name = base
		}
		if name == "" {
			continue // an unnamed expression column cannot be named in a write
		}
		lc := strings.ToLower(name)
		t.columns[lc] = base
		if base == "" {
			t.exprs[lc] = expr
		}
		t.order = append(t.order, lc)
	}
	if len(t.order) > 1 {
		for _, c := range t.order {
			if c == "*" {
				return nil, notUpdatable // a star among other items
			}
		}
	}
	return t, nil
}

// baseColumn maps a view column name to its base column; ok is false for a
// column the view does not have, and base is "" for one it computes.
func (t *viewTarget) baseColumn(col string) (string, bool) {
	if len(t.order) == 1 && t.order[0] == "*" {
		return col, true
	}
	base, ok := t.columns[strings.ToLower(col)]
	return base, ok
}

// rewriteViewDML returns stmt with a view target replaced by its base
// table, or stmt itself when it writes a table.
func (db *DB) rewriteViewDML(stmt query.Statement) (query.Statement, error) {
	switch s := stmt.(type) {
	case *query.InsertStmt:
		if db.catalog.HasInsteadOfTrigger(s.Table, "INSERT") {
			return stmt, nil // the view's INSTEAD OF trigger handles the write
		}
		t, isView, err := db.resolveViewTarget(s.Table, "INSERT")
		if err != nil || !isView {
			return stmt, err
		}
		return db.viewInsert(s, t)
	case *query.UpdateStmt:
		if s.From != nil || len(s.Joins) > 0 {
			return stmt, nil
		}
		if db.catalog.HasInsteadOfTrigger(s.Table, "UPDATE") {
			return stmt, nil // the view's INSTEAD OF trigger handles the write
		}
		t, isView, err := db.resolveViewTarget(s.Table, "UPDATE")
		if err != nil || !isView {
			return stmt, err
		}
		return viewUpdate(s, t)
	case *query.DeleteStmt:
		if len(s.Using) > 0 || len(s.Joins) > 0 || len(s.ExtraTargets) > 0 || s.Truncate {
			return stmt, nil
		}
		if db.catalog.HasInsteadOfTrigger(s.Table, "DELETE") {
			return stmt, nil // the view's INSTEAD OF trigger handles the write
		}
		t, isView, err := db.resolveViewTarget(s.Table, "DELETE")
		if err != nil || !isView {
			return stmt, err
		}
		return viewDelete(s, t)
	}
	return stmt, nil
}

func (db *DB) viewInsert(s *query.InsertStmt, t *viewTarget) (query.Statement, error) {
	cp := *s
	cp.Table = t.table
	names := s.Columns
	if len(names) == 0 {
		names = t.order
	}
	cols := make([]string, len(names))
	for i, n := range names {
		base, ok := t.baseColumn(n)
		if !ok {
			return nil, fmt.Errorf("Unknown column '%s' in 'field list'", n) //nolint:staticcheck // MySQL's message (1054)
		}
		if base == "" {
			return nil, fmt.Errorf("Column '%s' is not updatable", n) //nolint:staticcheck // MySQL's message (1348)
		}
		cols[i] = base
	}
	seen := map[string]bool{}
	for _, c := range t.order {
		base, _ := t.baseColumn(c)
		if seen[strings.ToLower(base)] {
			base = "" // one base column under two names: not insertable either
		}
		seen[strings.ToLower(base)] = true
		if base == "" {
			// A view computing a column takes no INSERT (MySQL's 1471);
			// naming that column is 1348, checked above.
			return nil, fmt.Errorf("The target table %s of the INSERT is not insertable-into", s.Table) //nolint:staticcheck // MySQL's message (1471)
		}
	}
	cp.Columns = cols
	if cp.OnConflict != nil {
		oc := *cp.OnConflict
		oc.DoUpdate = make([]*query.SetClause, len(cp.OnConflict.DoUpdate))
		for i, set := range cp.OnConflict.DoUpdate {
			base, ok := t.baseColumn(set.Column)
			if !ok || base == "" {
				return nil, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
			}
			c := *set
			c.Column = base
			c.Value = rewriteViewColumns(set.Value, t, []string{s.Table})
			oc.DoUpdate[i] = &c
		}
		cp.OnConflict = &oc
	}
	return &cp, nil
}

func viewUpdate(s *query.UpdateStmt, t *viewTarget) (query.Statement, error) {
	cp := *s
	qualifiers := []string{s.Table, s.Alias}
	cp.Table, cp.Alias = t.table, t.alias
	cp.Set = make([]*query.SetClause, len(s.Set))
	for i, set := range s.Set {
		base, ok := t.baseColumn(set.Column)
		if !ok {
			return nil, fmt.Errorf("Unknown column '%s' in 'field list'", set.Column) //nolint:staticcheck // MySQL's message (1054)
		}
		if base == "" {
			return nil, fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
		}
		c := *set
		c.Column, c.Table = base, ""
		c.Value = rewriteViewColumns(set.Value, t, qualifiers)
		cp.Set[i] = &c
	}
	cp.Where = andExprs(t.where, rewriteViewColumns(s.Where, t, qualifiers))
	cp.OrderBy = rewriteViewOrderBy(s.OrderBy, t, qualifiers)
	return &cp, nil
}

func viewDelete(s *query.DeleteStmt, t *viewTarget) (query.Statement, error) {
	cp := *s
	qualifiers := []string{s.Table, s.Alias}
	cp.Table, cp.Alias = t.table, t.alias
	cp.Where = andExprs(t.where, rewriteViewColumns(s.Where, t, qualifiers))
	cp.OrderBy = rewriteViewOrderBy(s.OrderBy, t, qualifiers)
	return &cp, nil
}

func rewriteViewOrderBy(orderBy []*query.OrderByExpr, t *viewTarget, qualifiers []string) []*query.OrderByExpr {
	if len(orderBy) == 0 {
		return orderBy
	}
	out := make([]*query.OrderByExpr, len(orderBy))
	for i, ob := range orderBy {
		c := *ob
		c.Expr = rewriteViewColumns(ob.Expr, t, qualifiers)
		out[i] = &c
	}
	return out
}

// andExprs is a AND b, either side possibly absent.
func andExprs(a, b query.Expression) query.Expression {
	switch {
	case a == nil:
		return b
	case b == nil:
		return a
	}
	return &query.BinaryExpr{Left: a, Operator: query.TokenAnd, Right: b}
}

// rewriteViewColumns returns a copy of e with each reference to a view
// column (unqualified, or qualified by one of qualifiers) replaced by its
// base column, qualified by the base table's alias when it has one.
func rewriteViewColumns(e query.Expression, t *viewTarget, qualifiers []string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		qualifier, column := columnRefParts(v.Interface().(query.Expression))
		if column == "" {
			return false
		}
		if qualifier != "" {
			matched := false
			for _, q := range qualifiers {
				if q != "" && strings.EqualFold(q, qualifier) {
					matched = true
				}
			}
			if !matched {
				return true
			}
		}
		base, ok := t.baseColumn(column)
		if !ok || !v.CanSet() {
			return true
		}
		if base == "" {
			// A computed view column reads as its expression.
			if e, has := t.exprs[strings.ToLower(column)]; has {
				e = query.CloneExpression(e)
				v.Set(reflect.ValueOf(&e).Elem())
			}
			return true
		}
		var ref query.Expression = &query.Identifier{Name: base}
		if t.alias != "" {
			ref = &query.QualifiedIdentifier{Table: t.alias, Column: base}
		}
		v.Set(reflect.ValueOf(&ref).Elem())
		return true
	})
	return holder.E
}

// aggregateNames are the aggregate functions a view may not compute when
// written through.
var aggregateNames = map[string]bool{
	"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true, "GROUP_CONCAT": true,
	"STD": true, "STDDEV": true, "STDDEV_POP": true, "STDDEV_SAMP": true, "VARIANCE": true,
	"VAR_POP": true, "VAR_SAMP": true, "BIT_AND": true, "BIT_OR": true, "BIT_XOR": true,
	"JSON_ARRAYAGG": true, "JSON_OBJECTAGG": true,
}

// hasAggregateCall reports whether e calls an aggregate function.
func hasAggregateCall(e query.Expression) bool {
	found := false
	walkUpsertColumns(reflect.ValueOf(&e).Elem(), func(v reflect.Value) bool {
		if fc, ok := v.Interface().(*query.FunctionCall); ok && aggregateNames[strings.ToUpper(fc.Name)] {
			found = true
		}
		return false
	})
	return found
}
