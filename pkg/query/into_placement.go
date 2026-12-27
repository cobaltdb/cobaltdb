package query

import (
	"errors"
	"reflect"
	"strings"
)

// errMisplacedInto is MySQL's 3954.
var errMisplacedInto = errors.New("Misplaced INTO clause, INTO is not allowed inside subqueries, and must be placed at end of UNION clauses.") //nolint:staticcheck // MySQL's message (3954)

// placeInto gives a top-level query statement's INTO clause to the
// statement as MySQL does, and refuses one anywhere else (3954):
//   - (SELECT ... INTO @v ...), parsed as SELECT * FROM (query) AS
//     __derived_n, assigns from the parenthesized query;
//   - INTO at the end of a set operation's last operand assigns from the
//     set operation's result (SELECT a UNION SELECT b INTO @v is 1172
//     with two rows);
//   - WITH ... SELECT ... INTO @v assigns from the WITH query.
//
// The last two become SELECT * FROM (statement) AS __derived_n INTO ...,
// which the engine runs like any SELECT ... INTO. INTO in a subquery, a
// derived table, a CTE or another set operation operand is 3954.
func (p *Parser) placeInto(stmt Statement) (Statement, error) {
	var top *SelectStmt
	switch s := stmt.(type) {
	case *SelectStmt:
		liftParenthesizedInto(s)
		top = s
	case *UnionStmt:
		if last := lastSetOpOperand(s); last != nil {
			liftParenthesizedInto(last)
			if hasInto(last) {
				top = p.intoWrapper(s, last)
				stmt = top
			}
		}
	case *SelectStmtWithCTE:
		if s.Select != nil {
			liftParenthesizedInto(s.Select)
			if hasInto(s.Select) {
				top = p.intoWrapper(s, s.Select)
				stmt = top
			}
		}
	default:
		return stmt, nil
	}
	if misplacedInto(stmt, top) {
		return nil, errMisplacedInto
	}
	return stmt, nil
}

func hasInto(s *SelectStmt) bool {
	return s != nil && (len(s.Into) > 0 || s.Outfile != nil)
}

// intoWrapper moves from's INTO clause onto SELECT * FROM (st).
func (p *Parser) intoWrapper(st Statement, from *SelectStmt) *SelectStmt {
	alias := p.nextDerivedTableAlias()
	w := &SelectStmt{
		Columns: []Expression{&StarExpr{}},
		From:    &TableRef{Name: alias, Alias: alias, SubqueryStmt: st},
		Into:    from.Into,
		Outfile: from.Outfile,
	}
	from.Into, from.Outfile = nil, nil
	return w
}

// lastSetOpOperand is the rightmost SELECT of a set operation, which
// holds an INTO written at its end.
func lastSetOpOperand(st Statement) *SelectStmt {
	for {
		switch s := st.(type) {
		case *UnionStmt:
			st = s.Right
		case *SelectStmt:
			return s
		default:
			return nil
		}
	}
}

// liftParenthesizedInto moves the INTO of a parenthesized query, (SELECT
// ... INTO @v), to the wrapper the parser made for it, through nested
// parentheses.
func liftParenthesizedInto(s *SelectStmt) {
	if s == nil || hasInto(s) || !parenthesizedWrapper(s) {
		return
	}
	inner := s.From.Subquery
	liftParenthesizedInto(inner)
	if hasInto(inner) {
		s.Into, s.Outfile = inner.Into, inner.Outfile
		inner.Into, inner.Outfile = nil, nil
	}
}

// parenthesizedWrapper reports whether s is the SELECT * FROM (query) AS
// __derived_n the parser makes for a parenthesized query.
func parenthesizedWrapper(s *SelectStmt) bool {
	return len(s.Columns) == 1 && isStar(s.Columns[0]) && s.From != nil && s.From.Subquery != nil &&
		strings.HasPrefix(s.From.Alias, "__derived_") && len(s.Joins) == 0 && s.Where == nil &&
		len(s.GroupBy) == 0 && s.Having == nil
}

func isStar(e Expression) bool {
	st, ok := e.(*StarExpr)
	return ok && st.Table == ""
}

// misplacedInto reports whether a SELECT of stmt other than top has an
// INTO clause.
func misplacedInto(stmt Statement, top *SelectStmt) bool {
	found := false
	seen := map[uintptr]bool{}
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if found {
			return
		}
		switch v.Kind() {
		case reflect.Interface:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Pointer:
			if v.IsNil() || seen[v.Pointer()] {
				return
			}
			seen[v.Pointer()] = true
			if s, ok := v.Interface().(*SelectStmt); ok && s != top && hasInto(s) {
				found = true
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
	walk(reflect.ValueOf(&stmt).Elem())
	return found
}
