package engine

import (
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// correlatedAggregateItem reports whether a SELECT's select list holds a
// scalar subquery that aggregates and reads the outer query's tables:
// MySQL 8.4 then sends the outer query's plain column references without
// their NOT NULL flag (SELECT a.id, (SELECT MAX(b.id) FROM b WHERE b.aid =
// a.g) FROM a sends id, a primary key, as nullable), while expressions
// over them keep it.
func correlatedAggregateItem(stmt *query.SelectStmt) bool {
	outer := map[string]bool{}
	add := func(ref *query.TableRef) {
		if ref == nil {
			return
		}
		if ref.Alias != "" {
			outer[strings.ToLower(ref.Alias)] = true
		} else if ref.Name != "" {
			outer[strings.ToLower(ref.Name)] = true
		}
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		add(j.Table)
	}
	if len(outer) == 0 {
		return false
	}
	found := false
	for _, col := range stmt.Columns {
		walkExpressionNodes(reflect.ValueOf(&col).Elem(), func(x query.Expression) bool {
			if found {
				return true
			}
			if _, ok := x.(*query.ExistsExpr); ok {
				return true
			}
			sub, ok := x.(*query.SubqueryExpr)
			if !ok || sub.Query == nil {
				return false
			}
			if selectAggregates(sub.Query) && readsQualifiers(sub.Query, outer) {
				found = true
			}
			return true
		})
	}
	return found
}

// selectAggregates reports whether a SELECT's select list calls an
// aggregate outside subqueries.
func selectAggregates(stmt *query.SelectStmt) bool {
	found := false
	for _, col := range stmt.Columns {
		walkExpressionNodes(reflect.ValueOf(&col).Elem(), func(x query.Expression) bool {
			switch e := x.(type) {
			case *query.SubqueryExpr, *query.ExistsExpr:
				return true
			case *query.FunctionCall:
				if isWhereAggregate(e) {
					found = true
					return true
				}
			}
			return false
		})
	}
	return found
}

// readsQualifiers reports whether a query names a column qualified by one
// of the given tables that its own FROM does not declare.
func readsQualifiers(stmt *query.SelectStmt, outer map[string]bool) bool {
	own := map[string]bool{}
	for _, ref := range append([]*query.TableRef{stmt.From}, joinTables(stmt)...) {
		if ref == nil {
			continue
		}
		if ref.Alias != "" {
			own[strings.ToLower(ref.Alias)] = true
		} else if ref.Name != "" {
			own[strings.ToLower(ref.Name)] = true
		}
	}
	found := false
	holder := struct{ S *query.SelectStmt }{stmt}
	walkExpressionNodes(reflect.ValueOf(&holder).Elem().Field(0), func(x query.Expression) bool {
		if q, ok := x.(*query.QualifiedIdentifier); ok {
			t := strings.ToLower(q.Table)
			if outer[t] && !own[t] {
				found = true
			}
		}
		return found
	})
	return found
}

func joinTables(stmt *query.SelectStmt) []*query.TableRef {
	out := make([]*query.TableRef, 0, len(stmt.Joins))
	for _, j := range stmt.Joins {
		out = append(out, j.Table)
	}
	return out
}

// walkExpressionNodes calls visit on every expression under v, entering
// subqueries; visit returns true to skip a node's children.
func walkExpressionNodes(v reflect.Value, visit func(query.Expression) bool) {
	switch v.Kind() {
	case reflect.Interface:
		if v.IsNil() {
			return
		}
		if x, ok := v.Interface().(query.Expression); ok {
			if visit(x) {
				return
			}
			if e := v.Elem(); e.Kind() == reflect.Pointer {
				if !e.IsNil() {
					walkExpressionNodes(e.Elem(), visit) // visited above
				}
				return
			}
		}
		walkExpressionNodes(v.Elem(), visit)
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		if x, ok := v.Interface().(query.Expression); ok {
			if visit(x) {
				return
			}
		}
		walkExpressionNodes(v.Elem(), visit)
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				walkExpressionNodes(v.Field(i), visit)
			}
		}
	case reflect.Slice, reflect.Array:
		for i := 0; i < v.Len(); i++ {
			walkExpressionNodes(v.Index(i), visit)
		}
	}
}
