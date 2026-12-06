package catalog

import (
	"math"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// bindErrors keeps, of the errors the static bind checks find
// (checkForwardAliasRefs, checkOuterAmbiguityAt), the one whose reference
// MySQL resolves first. MySQL 8.0.46 and 8.4.13 report the first binding
// error. Resolution goes clause by clause: the SELECT list item by item
// before WHERE and ORDER BY. Within a clause it goes left to right, and a
// subquery is resolved whole (in the same clause order) where it stands. So
//
//	SELECT (SELECT id) AS v, (SELECT w) AS v2, 1 AS w FROM m p, m q
//
// is 1052 for id, and the same items in the other order are 1247 for w.
type bindErrors struct {
	order map[*query.Identifier]int
	seq   int
	err   error
}

// newBindErrors numbers stmt's identifiers in that order. It only reads the
// statement.
func newBindErrors(stmt *query.SelectStmt) *bindErrors {
	b := &bindErrors{order: map[*query.Identifier]int{}}
	b.numberQuery(stmt)
	return b
}

// note records err for the reference id unless an earlier one has an error.
// A reference outside the numbering comes last.
func (b *bindErrors) note(id *query.Identifier, err error) {
	seq, ok := b.order[id]
	if !ok {
		seq = math.MaxInt
	}
	if b.err == nil || seq < b.seq {
		b.err, b.seq = err, seq
	}
}

func (b *bindErrors) numberQuery(q *query.SelectStmt) {
	if q == nil {
		return
	}
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			if e != nil {
				b.number(reflect.ValueOf(e))
			}
		}
	}
}

var queryPackagePath = reflect.TypeOf(query.SelectStmt{}).PkgPath()

// number walks an expression in field order (operands left to right),
// numbering identifiers and resolving nested queries where they stand. It
// stays within the query package's node types and does not enter FROM
// sources (derived tables are bound as statements of their own).
func (b *bindErrors) number(v reflect.Value) {
	switch v.Kind() {
	case reflect.Interface:
		if !v.IsNil() {
			b.number(v.Elem())
		}
	case reflect.Pointer:
		if v.IsNil() {
			return
		}
		switch n := v.Interface().(type) {
		case *query.Identifier:
			if _, seen := b.order[n]; !seen {
				b.order[n] = len(b.order)
			}
			return
		case *query.SelectStmt:
			b.numberQuery(n)
			return
		case *query.TableRef:
			return
		}
		if v.Elem().Kind() == reflect.Struct && v.Elem().Type().PkgPath() != queryPackagePath {
			return
		}
		b.number(v.Elem())
	case reflect.Struct:
		if v.Type().PkgPath() != queryPackagePath {
			return
		}
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				b.number(v.Field(i))
			}
		}
	case reflect.Slice:
		for i := 0; i < v.Len(); i++ {
			b.number(v.Index(i))
		}
	}
}

// unqualifiedColumnIdents is unqualifiedColumnNames' identifier nodes.
func unqualifiedColumnIdents(expr query.Expression) []*query.Identifier {
	var ids []*query.Identifier
	walkColumnRefs(expr, func(e query.Expression) {
		if x, ok := e.(*query.Identifier); ok && !strings.Contains(x.Name, ".") {
			ids = append(ids, x)
		}
	})
	return ids
}
