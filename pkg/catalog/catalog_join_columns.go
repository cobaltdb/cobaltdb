package catalog

import (
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A joined table no index serves is read whole and kept for every batch of
// main rows (joinRightCache), every column of every row: `SELECT COUNT(*)
// FROM t2 JOIN t ON t.id % 1000 = t2.id` held all of t's 1M rows, 890 MB,
// to read one column. joinReadColumns marks the columns of the joined table
// the statement can read; the others are left NULL in the kept rows
// (resolveJoinTable), whose kept values are copied out of the scan's
// blocks.

// joinColumnPruningOff keeps every column (tests compare both).
var joinColumnPruningOff bool

// SetJoinColumnPruning turns the pruning of joined tables' kept columns on
// or off and returns a function restoring the previous setting (tests).
func SetJoinColumnPruning(on bool) func() {
	old := joinColumnPruningOff
	joinColumnPruningOff = !on
	return func() { joinColumnPruningOff = old }
}

// joinReadColumns marks the columns of the joined table alias (with cols)
// that stmt names anywhere, subqueries included, so extra columns may be
// kept but none is missed. nil keeps every column: a star for the table
// (or unqualified) outside subqueries, a NATURAL or USING join, a
// predicate evaluated as Go code, or an expression too deep to walk.
func joinReadColumns(stmt *query.SelectStmt, alias string, cols []ColumnDef) []bool {
	if joinColumnPruningOff || stmt == nil || alias == "" {
		return nil
	}
	for _, j := range stmt.Joins {
		if j == nil || j.Natural || len(j.Using) > 0 {
			return nil
		}
	}
	keep := make([]bool, len(cols))
	all := false
	mark := func(table, name string) {
		if table != "" && !strings.EqualFold(table, alias) {
			return
		}
		for i := range cols {
			if strings.EqualFold(cols[i].Name, name) {
				keep[i] = true
			}
		}
	}
	star := func(table string, nested bool) {
		if !nested && (table == "" || strings.EqualFold(table, alias)) {
			all = true
		}
	}
	// nested: inside a subquery, whose stars expand its own tables;
	// funcArg: an argument of a function call (COUNT(*) reads no column).
	var visit func(v reflect.Value, depth int, nested, funcArg bool)
	visit = func(v reflect.Value, depth int, nested, funcArg bool) {
		if all || !v.IsValid() {
			return
		}
		if depth > 512 {
			all = true
			return
		}
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *query.Identifier:
				mark("", x.Name)
				return
			case *query.QualifiedIdentifier:
				mark(x.Table, x.Column)
				return
			case *query.ColumnRef:
				if x.Column == "*" {
					star(x.Table, nested)
				} else {
					mark(x.Table, x.Column)
				}
				return
			case *query.StarExpr:
				if !funcArg {
					star(x.Table, nested)
				}
				return
			case *query.PredicateFunc:
				all = true
				return
			case *query.FunctionCall:
				fv := reflect.ValueOf(x).Elem()
				for i := 0; i < fv.NumField(); i++ {
					f := fv.Type().Field(i)
					if !f.IsExported() {
						continue
					}
					if f.Name == "Args" {
						for a := 0; a < fv.Field(i).Len(); a++ {
							visit(fv.Field(i).Index(a), depth+1, nested, true)
						}
						continue
					}
					visit(fv.Field(i), depth+1, nested, false)
				}
				return
			case *query.SelectStmt:
				if x != stmt {
					nested = true
				}
			}
			visit(v.Elem(), depth+1, nested, false)
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					visit(v.Field(i), depth+1, nested, false)
				}
			}
		case reflect.Slice, reflect.Array:
			for i := 0; i < v.Len(); i++ {
				visit(v.Index(i), depth+1, nested, false)
			}
		case reflect.Map:
			iter := v.MapRange()
			for iter.Next() {
				visit(iter.Value(), depth+1, nested, false)
			}
		}
	}
	visit(reflect.ValueOf(stmt), 0, false, false)
	if all {
		return nil
	}
	for _, k := range keep {
		if !k {
			return keep
		}
	}
	return nil // every column is read
}
