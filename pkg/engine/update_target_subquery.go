package engine

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL refuses an UPDATE, DELETE or INSERT ... VALUES whose subquery
// reads the table being changed (1093 "You can't specify target table 't'
// for update in FROM clause"), unless it reads it through a derived table,
// which MySQL materializes first; DELETE FROM t WHERE id IN (SELECT id
// FROM t WHERE ...) ran here. SQLite and PostgreSQL allow it, so only
// MySQL protocol sessions (those with MySQL's UPDATE SET order) get the
// refusal.

// errTargetTableInSubquery is MySQL's 1093.
func errTargetTableInSubquery(table string) error {
	return fmt.Errorf("You can't specify target table '%s' for update in FROM clause", table) //nolint:staticcheck // MySQL's message (1093)
}

// targetTableInSubquery returns the target of stmt a subquery of it reads
// directly, or "".
func targetTableInSubquery(stmt query.Statement) string {
	var targets []string
	var exprs []interface{}
	// alias is the changed table's alias: MySQL's error names the target
	// as the statement wrote it.
	alias := ""
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		targets = append(targets, s.Table)
		alias = s.Alias
		for _, set := range s.Set {
			if set != nil {
				exprs = append(exprs, set.Value)
				if set.Table != "" {
					targets = append(targets, set.Table)
				}
			}
		}
		exprs = append(exprs, s.Where, s.OrderBy)
	case *query.DeleteStmt:
		if !s.KeepFrom {
			targets = append(targets, s.Table)
			alias = s.Alias
		}
		targets = append(targets, s.ExtraTargets...)
		exprs = append(exprs, s.Where, s.OrderBy)
	case *query.InsertStmt:
		if s.Select != nil {
			return "" // INSERT ... SELECT may read its target
		}
		targets = append(targets, s.Table)
		exprs = append(exprs, s.Values)
	default:
		return ""
	}
	found := ""
	var check func(sel *query.SelectStmt)
	check = func(sel *query.SelectStmt) {
		if found != "" || sel == nil {
			return
		}
		var refTables func(ref *query.TableRef)
		refTables = func(ref *query.TableRef) {
			switch {
			case ref == nil, found != "":
			case ref.JoinGroup != nil:
				refTables(ref.JoinGroup.From)
				for _, j := range ref.JoinGroup.Joins {
					if j != nil {
						refTables(j.Table)
					}
				}
			case ref.Subquery != nil, ref.SubqueryStmt != nil, ref.JSONTable != nil:
				// A derived table is materialized first.
			case ref.Name != "":
				for _, t := range targets {
					if t != "" && strings.EqualFold(t, ref.Name) {
						found = ref.Name
						return
					}
				}
			}
		}
		refTables(sel.From)
		var inner []interface{}
		for _, j := range sel.Joins {
			if j != nil {
				refTables(j.Table)
				inner = append(inner, j.Condition)
			}
		}
		inner = append(inner, sel.Columns, sel.Where, sel.Having, sel.GroupBy, sel.OrderBy)
		for _, e := range inner {
			eachSubquery(reflect.ValueOf(e), check)
		}
	}
	for _, e := range exprs {
		eachSubquery(reflect.ValueOf(e), check)
	}
	if found != "" && alias != "" && len(targets) > 0 && strings.EqualFold(found, targets[0]) {
		return alias
	}
	return found
}

var selectStmtType = reflect.TypeOf(&query.SelectStmt{})

// eachSubquery calls fn for each SELECT in v that is not inside another.
func eachSubquery(v reflect.Value, fn func(*query.SelectStmt)) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			eachSubquery(v.Elem(), fn)
		}
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		if v.Type() == selectStmtType {
			fn(v.Interface().(*query.SelectStmt))
			return
		}
		eachSubquery(v.Elem(), fn)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				eachSubquery(v.Field(i), fn)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			eachSubquery(v.Index(i), fn)
		}
	}
}

// updateSetQualifierError is MySQL's 1054 for SET q.col of a single-table
// UPDATE whose q is not the table's name, or its alias when it has one
// (compared as written, as MySQL compares table names): the assignment
// was dropped or applied to the table anyway.
func updateSetQualifierError(stmt query.Statement) error {
	u, ok := stmt.(*query.UpdateStmt)
	if !ok || u.From != nil || len(u.Joins) > 0 {
		return nil
	}
	valid := u.Alias
	if valid == "" {
		valid = u.Table
	}
	for _, set := range u.Set {
		if set != nil && set.Table != "" && set.Table != valid {
			return fmt.Errorf("Unknown column '%s.%s' in 'field list'", set.Table, set.Column) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	return nil
}
