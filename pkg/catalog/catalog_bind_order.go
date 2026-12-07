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
//
// A nested query's own FROM clause is bound before its clauses
// (noteQuery): its place is just before its first identifier. Its window
// specifications are bound after all its clauses (MySQL's setup_windows
// runs after ORDER BY): windows in order of appearance, each PARTITION BY
// before its ORDER BY, so
//
//	SELECT SUM(x) OVER (PARTITION BY id) AS s, nosuch FROM ...
//
// is 1054 for nosuch in the field list before any error of id.
type bindErrors struct {
	// order numbers column references (*query.Identifier and
	// *query.QualifiedIdentifier nodes).
	order map[query.Expression]int
	start map[*query.SelectStmt]int
	seq   int
	err   error
	// fromQuery is, when err is a nested query's FROM error, the query of
	// the statement's own clauses enclosing it (noteNestedFromAmbiguity).
	fromQuery *query.SelectStmt
	// window reports that err is a window specification's (noteWindow).
	window bool
	// nested reports that err was noted while noting nested queries' own
	// merged-name errors (noteNestedWindowQueries): an earlier unknown
	// column's 1054 precedes it, as it does a window's. noting is set
	// during that pass (notingWindowQuery for a nested query with windows
	// of its own), and windowQueryNoted records that such a query noted an
	// error.
	nested           bool
	noting           int
	windowQueryNoted bool
	// windows collects, while a query is numbered, its window expressions
	// whose specifications are numbered after its clauses.
	windows []*query.WindowExpr
}

// newBindErrors numbers stmt's identifiers in that order. It only reads the
// statement.
func newBindErrors(stmt *query.SelectStmt) *bindErrors {
	b := &bindErrors{order: map[query.Expression]int{}, start: map[*query.SelectStmt]int{}}
	b.numberQuery(stmt)
	return b
}

// note records err for the reference id unless an earlier one has an error.
// A reference outside the numbering comes last.
func (b *bindErrors) note(id *query.Identifier, err error) {
	seq := math.MaxInt
	if n, ok := b.order[id]; ok {
		seq = 2*n + 1
	}
	b.keep(seq, err)
}

// noteQuery records err for the FROM clause of the nested query q, bound
// before q's own references.
// It reports whether err is now the one kept.
func (b *bindErrors) noteQuery(q *query.SelectStmt, err error) bool {
	seq := math.MaxInt
	if n, ok := b.start[q]; ok {
		seq = 2 * n
	}
	return b.keep(seq, err)
}

// refSeq is the place of the column reference ref (MaxInt outside the
// numbering).
func (b *bindErrors) refSeq(ref query.Expression) int {
	if n, ok := b.order[ref]; ok {
		return 2*n + 1
	}
	return math.MaxInt
}

// noteWindow is note for a reference in a window specification, whose
// error an earlier unknown column's 1054 precedes (unknownColumnBefore).
func (b *bindErrors) noteWindow(id *query.Identifier, err error) {
	seq := math.MaxInt
	if n, ok := b.order[id]; ok {
		seq = 2*n + 1
	}
	if b.keep(seq, err) {
		b.window = true
	}
}

// noting values (bindErrors.noting).
const (
	notingNone = iota
	notingQuery
	notingWindowQuery
)

func (b *bindErrors) keep(seq int, err error) bool {
	if b.noting == notingWindowQuery {
		b.windowQueryNoted = true
	}
	if b.err == nil || seq < b.seq {
		b.err, b.seq, b.fromQuery, b.window, b.nested = err, seq, nil, false, b.noting != notingNone
		return true
	}
	return false
}

func (b *bindErrors) numberQuery(q *query.SelectStmt) {
	if q == nil {
		return
	}
	if _, seen := b.start[q]; !seen {
		b.start[q] = len(b.order)
	}
	outer := b.windows
	b.windows = nil
	for _, exprs := range queryClauseExprs(q) {
		for _, e := range exprs {
			if e != nil {
				b.number(reflect.ValueOf(e))
			}
		}
	}
	for _, w := range windowSpecOrder(b.windows) {
		b.number(reflect.ValueOf(w))
	}
	b.windows = outer
}

// windowSpecOrder lists the specification expressions of windows in the
// order MySQL binds them: window by window, PARTITION BY then ORDER BY.
func windowSpecOrder(windows []*query.WindowExpr) []query.Expression {
	var out []query.Expression
	for _, w := range windows {
		for _, p := range w.PartitionBy {
			if p != nil {
				out = append(out, p)
			}
		}
		for _, ob := range w.OrderBy {
			if ob != nil && ob.Expr != nil {
				out = append(out, ob.Expr)
			}
		}
	}
	return out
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
		case *query.Identifier, *query.QualifiedIdentifier:
			ref := n.(query.Expression)
			if _, seen := b.order[ref]; !seen {
				b.order[ref] = len(b.order)
			}
			return
		case *query.SelectStmt:
			b.numberQuery(n)
			return
		case *query.TableRef:
			return
		case *query.WindowExpr:
			// The specification waits for the end of the query's clauses
			// (numberQuery).
			b.number(reflect.ValueOf(n.Args))
			b.number(reflect.ValueOf(n.Filter))
			b.windows = append(b.windows, n)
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
