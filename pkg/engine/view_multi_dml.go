package engine

import (
	"context"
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
func (db *DB) rewriteMultiTableViewUpdate(ctx context.Context, s *query.UpdateStmt, args []interface{}) (query.Statement, error) {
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
	var checks []viewAfterCheck
	slots := []viewRefSlot{{&cp.Table, &cp.Alias}}
	joinOf := []*query.JoinClause{nil}
	for _, j := range cp.Joins {
		if j.Table != nil && j.Table.Subquery == nil && j.Table.SubqueryStmt == nil && j.Table.JoinGroup == nil {
			slots = append(slots, viewRefSlot{&j.Table.Name, &j.Table.Alias})
			joinOf = append(joinOf, j)
		}
	}
	for si, slot := range slots {
		q := slot.qualifier()
		if !targets[strings.ToLower(q)] {
			continue
		}
		if !db.catalog.HasInsteadOfTrigger(*slot.name, "UPDATE") {
			if view, verr := db.catalog.GetView(*slot.name); verr == nil && view != nil && len(view.Joins) > 0 {
				if _, isTable := db.catalog.ColumnExists(*slot.name, ""); !isTable {
					if err := db.spliceJoinViewTarget(cp, joinOf[si], view, *slot.name, q, mainQ); err != nil {
						return nil, err
					}
					continue
				}
			}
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
		if tt.check != nil {
			// The view's check option over its rows after SET, the
			// assignments read in order (checked below, once every view
			// target is rewritten).
			after := tt.check
			for i := len(cp.Set) - 1; i >= 0; i-- {
				set := cp.Set[i]
				if strings.EqualFold(set.Table, q) || (set.Table == "" && strings.EqualFold(q, mainQ)) {
					after = substituteColumns(after, map[string]query.Expression{strings.ToLower(set.Column): set.Value}, q, q)
				}
			}
			checks = append(checks, viewAfterCheck{view: *slot.name, after: after, qualifier: q, table: t.table})
		}
		*slot.name, *slot.alias = t.table, q
	}
	for _, c := range checks {
		holds := &query.FunctionCall{Name: "IFNULL", Args: []query.Expression{c.after, &query.NumberLiteral{Value: 0, Raw: "0"}}}
		if cp.Ignore {
			// UPDATE IGNORE leaves the rows the change would take out of
			// the view, as MySQL does.
			cp.Where = andExprs(cp.Where, holds)
			continue
		}
		failed, err := db.firstJoinedRowsFail(ctx, cp, c, holds, args)
		if err != nil {
			return nil, err
		}
		if failed {
			return nil, errCheckOption(c.view)
		}
	}
	return cp, nil
}

// viewAfterCheck is a view target's check option over its rows after a
// multi-table UPDATE's SET.
type viewAfterCheck struct {
	view  string
	after query.Expression
	// qualifier and table name the view's base table in the statement.
	qualifier, table string
}

// firstJoinedRowsFail reports whether a view target's check option fails
// for a row the UPDATE changes. A row joined to several rows takes the
// first one's values, as MySQL applies them (and the UPDATE does), so only
// that pair is checked; a table without a primary key checks every pair.
func (db *DB) firstJoinedRowsFail(ctx context.Context, cp *query.UpdateStmt, c viewAfterCheck, holds query.Expression, args []interface{}) (bool, error) {
	notHolds := &query.UnaryExpr{Operator: query.TokenNot, Expr: holds}
	var pk []string
	if def, err := db.catalog.GetTable(c.table); err == nil {
		pk = def.PrimaryKey
	}
	probe := &query.SelectStmt{
		From:  &query.TableRef{Name: cp.Table, Alias: cp.Alias},
		Joins: cp.Joins,
	}
	if len(pk) == 0 {
		probe.Columns = []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}}
		probe.Where = andExprs(cp.Where, notHolds)
		probe.Limit = &query.NumberLiteral{Value: 1, Raw: "1"}
		rows, err := db.query(ctx, "", probe, args)
		if err != nil {
			return false, err
		}
		defer rows.Close()
		return rows.Next(), nil
	}
	for _, col := range pk {
		probe.Columns = append(probe.Columns, &query.QualifiedIdentifier{Table: c.qualifier, Column: col})
	}
	probe.Columns = append(probe.Columns, notHolds)
	probe.Where = cp.Where
	rows, err := db.query(ctx, "", probe, args)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	seen := map[string]bool{}
	vals := make([]interface{}, len(pk)+1)
	ptrs := make([]interface{}, len(vals))
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return false, err
		}
		key := fmt.Sprintf("%#v", vals[:len(pk)])
		if seen[key] {
			continue
		}
		seen[key] = true
		switch x := vals[len(pk)].(type) {
		case bool:
			if x {
				return true, nil
			}
		case nil:
		default:
			if fmt.Sprint(x) != "0" {
				return true, nil
			}
		}
	}
	return false, nil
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
	tt.check = requalifyColumns(t.check, names, q)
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

// spliceJoinViewTarget replaces a view over inner joins of base tables
// that a multi-table UPDATE writes (qualifier q, in join, or the first
// table when join is nil) by its tables and joins, as MySQL writes through
// it: the statement's q.col references become the view's column
// expressions, SET targets the base column (1348 for a computed one, 1393
// for two base tables), the view's WHERE is ANDed in and the view's ON
// condition of a joined view moves to the WHERE. Views with a check
// option, grouping, outer joins or tables named like the statement's keep
// the not-updatable error.
func (db *DB) spliceJoinViewTarget(cp *query.UpdateStmt, join *query.JoinClause, view *query.SelectStmt, name, q, mainQ string) error {
	notUpdatable := viewNotUpdatable(name, "UPDATE")
	if db.catalog.ViewIsTemptable(name) || db.catalog.ViewHasCheckOption(name) ||
		len(view.GroupBy) > 0 || view.Having != nil || view.Distinct || view.Limit != nil || view.Offset != nil ||
		len(cp.Returning) > 0 || view.From == nil {
		return notUpdatable
	}
	if every, _ := query.ViewWriteBlockers(view); every {
		return notUpdatable
	}
	if join != nil && join.Type != query.TokenInner && join.Type != query.TokenCross && join.Type != query.TokenJoin {
		return notUpdatable
	}
	m, err := db.mapJoinViewColumns(view, notUpdatable)
	if err != nil {
		return err
	}
	inner := map[string]bool{}
	for _, ref := range m.refs {
		qq := ref.Alias
		if qq == "" {
			qq = ref.Name
		}
		inner[strings.ToLower(qq)] = true
	}
	outer := []string{}
	if join != nil {
		outer = append(outer, qualifierOf(cp.Table, cp.Alias))
	}
	for _, j := range cp.Joins {
		if j != join && j.Table != nil {
			outer = append(outer, qualifierOf(j.Table.Name, j.Table.Alias))
		}
	}
	for _, o := range outer {
		if inner[strings.ToLower(o)] {
			return notUpdatable
		}
	}
	target := ""
	for _, set := range cp.Set {
		if !strings.EqualFold(set.Table, q) && (set.Table != "" || !strings.EqualFold(q, mainQ)) {
			continue
		}
		lc := strings.ToLower(set.Column)
		if _, ok := m.exprs[lc]; !ok {
			return fmt.Errorf("Unknown column '%s' in 'field list'", set.Column) //nolint:staticcheck // MySQL's message (1054)
		}
		owner, plain := m.owners[lc]
		if !plain {
			return fmt.Errorf("Column '%s' is not updatable", set.Column) //nolint:staticcheck // MySQL's message (1348)
		}
		if target == "" {
			target = owner
		} else if !strings.EqualFold(target, owner) {
			return fmt.Errorf("Can not modify more than one base table through a join view '%s'", name) //nolint:staticcheck // MySQL's message (1393)
		}
		set.Table, set.Column = owner, m.bases[lc]
	}
	for _, set := range cp.Set {
		set.Value = substituteQualified(set.Value, m.exprs, q)
	}
	for _, j := range cp.Joins {
		j.Condition = substituteQualified(j.Condition, m.exprs, q)
	}
	cp.Where = substituteQualified(cp.Where, m.exprs, q)
	from := *view.From
	viewJoins := make([]*query.JoinClause, len(view.Joins))
	for i, j := range view.Joins {
		c := *j
		t := *j.Table
		c.Table = &t
		c.Condition = query.CloneExpression(j.Condition)
		viewJoins[i] = &c
	}
	if join == nil {
		cp.Table, cp.Alias = from.Name, from.Alias
		cp.Joins = append(viewJoins, cp.Joins...)
	} else {
		joins := make([]*query.JoinClause, 0, len(cp.Joins)+len(viewJoins))
		for _, j := range cp.Joins {
			if j != join {
				joins = append(joins, j)
				continue
			}
			cp.Where = andExprs(j.Condition, cp.Where)
			joins = append(joins, &query.JoinClause{Type: query.TokenCross, Table: &from})
			joins = append(joins, viewJoins...)
		}
		cp.Joins = joins
	}
	cp.Where = andExprs(query.CloneExpression(view.Where), cp.Where)
	return nil
}

func qualifierOf(name, alias string) string {
	if alias != "" {
		return alias
	}
	return name
}

// substituteQualified returns a copy of e with column references qualified
// by q replaced by values (by lower-case column name).
func substituteQualified(e query.Expression, values map[string]query.Expression, q string) query.Expression {
	if e == nil {
		return nil
	}
	holder := struct{ E query.Expression }{query.CloneExpression(e)}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		qualifier, column := columnRefParts(v.Interface().(query.Expression))
		if column == "" {
			return false
		}
		if !strings.EqualFold(qualifier, q) {
			return true
		}
		if repl, ok := values[strings.ToLower(column)]; ok && v.CanSet() {
			r := query.CloneExpression(repl)
			v.Set(reflect.ValueOf(&r).Elem())
		}
		return true
	})
	return holder.E
}
