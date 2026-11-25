package query

import (
	"reflect"
	"strings"
)

// ViewWriteBlockers reports the parts of a view's query that make MySQL
// refuse writes through it although its shape (one base table or inner
// joins, no grouping) allows them:
//   - every: a window function in the select list, or, for a view of one
//     table, a subquery in the WHERE that reads that table (UPDATE,
//     DELETE and INSERT are 1288/1471);
//   - insertDelete: a subquery in the select list of a view of one table
//     (INSERT and DELETE are refused; UPDATE may set the other columns).
//
// Either makes information_schema.VIEWS.IS_UPDATABLE NO. A join view's
// UPDATE is refused when a WHERE subquery reads the table it changes
// (SubqueryTablesIn), which IS_UPDATABLE does not show, as in MySQL.
func ViewWriteBlockers(view *SelectStmt) (every, insertDelete bool) {
	if view == nil {
		return false, false
	}
	for _, item := range view.Columns {
		window, subqueries := windowsAndSubqueries(item)
		if window {
			return true, true
		}
		if len(subqueries) > 0 && len(view.Joins) == 0 {
			insertDelete = true
		}
	}
	if len(view.Joins) == 0 && view.From != nil && view.From.Name != "" &&
		SubqueryTablesIn(view.Where)[strings.ToLower(view.From.Name)] {
		return true, true
	}
	return false, insertDelete
}

// SubqueryTablesIn is the set of tables (lower case) the subqueries of e
// read.
func SubqueryTablesIn(e Expression) map[string]bool {
	tables := map[string]bool{}
	if e == nil {
		return tables
	}
	_, subqueries := windowsAndSubqueries(e)
	for _, sq := range subqueries {
		for _, t := range TablesReadBy(sq) {
			tables[strings.ToLower(t)] = true
		}
	}
	return tables
}

// windowsAndSubqueries reports whether e holds a window function outside
// its subqueries, and the subqueries it holds.
func windowsAndSubqueries(e Expression) (window bool, subqueries []*SelectStmt) {
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		switch v.Kind() {
		case reflect.Interface, reflect.Pointer:
			if v.IsNil() {
				return
			}
			switch x := v.Interface().(type) {
			case *WindowExpr:
				window = true
				return
			case *SelectStmt:
				subqueries = append(subqueries, x)
				return
			}
			walk(v.Elem())
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	walk(reflect.ValueOf(&e).Elem())
	return window, subqueries
}
