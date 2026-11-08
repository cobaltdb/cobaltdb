package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Comma joins. `FROM p, i, h WHERE p.itemid = i.itemid AND i.hostid =
// h.hostid` parses to cross joins without conditions, and the join passes
// built the cartesian product before the WHERE filtered it: three tables of
// 2,000 rows hit the 10,000,000 intermediate-row limit, and Zabbix's
// configuration sync (item_parameter x items x hosts) took the server past
// 3 GB. MySQL's optimizer uses the WHERE equalities as join conditions;
// whereConditionsIntoJoins copies each WHERE conjunct into the condition of
// the inner or cross join that brings in the last table it references, so
// the indexed and hash joins serve it. The WHERE keeps every conjunct.

// whereConditionsIntoJoins returns stmt, or a copy whose condition-less
// joins carry the WHERE conjuncts they can evaluate. A conjunct qualifies
// when every column in it is qualified by a table of the FROM list up to
// and including the join's table, it references the join's table, and it
// cannot fail: only comparisons, IS NULL, IN lists, BETWEEN and LIKE over
// columns, literals and placeholders, combined with AND/OR/NOT. The join
// evaluates it on row pairs the WHERE would never see, so an expression
// that can raise an error (arithmetic overflow, division by zero in a
// strict context, a function's argument check) must stay in the WHERE
// only. Statements with RIGHT or FULL joins are left alone: a filter moved
// before them would keep rows they null-extend.
func whereConditionsIntoJoins(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil || stmt.Where == nil || len(stmt.Joins) == 0 || stmt.From == nil {
		return stmt
	}
	position := map[string]int{} // lower-cased table alias -> position in FROM
	add := func(ref *query.TableRef, pos int) bool {
		if ref == nil {
			return false
		}
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		if name == "" {
			return false
		}
		key := strings.ToLower(name)
		if _, dup := position[key]; dup {
			return false
		}
		position[key] = pos
		return true
	}
	if !add(stmt.From, 0) {
		return stmt
	}
	for i, j := range stmt.Joins {
		if j == nil || j.Type == query.TokenRight || j.Type == query.TokenFull || j.Type == query.TokenOuter {
			return stmt
		}
		if !add(j.Table, i+1) {
			return stmt
		}
	}
	var out *query.SelectStmt
	for _, conjunct := range whereConjuncts(stmt.Where) {
		last, ok := conjunctTables(conjunct, position)
		if !ok || last == 0 {
			continue
		}
		j := stmt.Joins[last-1]
		// Only joins without a condition of their own (comma lists, CROSS
		// JOIN, JOIN without ON): those are the ones that multiplied rows.
		if j.Natural || len(j.Using) > 0 || j.Condition != nil {
			continue
		}
		switch j.Type {
		case query.TokenCross, query.TokenInner, query.TokenJoin, 0:
		default:
			continue
		}
		if out == nil {
			copied := *stmt
			copied.Joins = make([]*query.JoinClause, len(stmt.Joins))
			copy(copied.Joins, stmt.Joins)
			out = &copied
		}
		if out.Joins[last-1] == stmt.Joins[last-1] {
			clause := *stmt.Joins[last-1]
			out.Joins[last-1] = &clause
		}
		clause := out.Joins[last-1]
		if clause.Type == query.TokenCross {
			clause.Type = query.TokenInner
		}
		if clause.Condition == nil {
			clause.Condition = conjunct
		} else { // an earlier conjunct of this statement
			clause.Condition = &query.BinaryExpr{Left: clause.Condition, Operator: query.TokenAnd, Right: conjunct}
		}
	}
	if out == nil {
		return stmt
	}
	return out
}

// conjunctTables reports the highest FROM position the columns of e refer
// to, and false when e cannot be moved into a join condition: a column that
// is unqualified or qualified by a table not in this FROM list (an outer
// query's), or a node other than column references, literals,
// placeholders, comparisons, AND/OR/NOT, IS NULL, IN lists, BETWEEN and
// LIKE.
func conjunctTables(e query.Expression, position map[string]int) (int, bool) {
	last := 0
	var walk func(e query.Expression) bool
	walk = func(e query.Expression) bool {
		switch x := e.(type) {
		case nil:
			return true
		case *query.QualifiedIdentifier:
			pos, ok := position[strings.ToLower(x.Table)]
			if !ok {
				return false
			}
			if pos > last {
				last = pos
			}
			return true
		case *query.StringLiteral, *query.NumberLiteral, *query.BooleanLiteral, *query.NullLiteral, *query.PlaceholderExpr:
			return true
		case *query.BinaryExpr:
			switch x.Operator {
			case query.TokenEq, query.TokenNeq, query.TokenLt, query.TokenGt, query.TokenLte, query.TokenGte,
				query.TokenNullSafeEq, query.TokenAnd, query.TokenOr:
				return walk(x.Left) && walk(x.Right)
			}
			return false
		case *query.UnaryExpr:
			return x.Operator == query.TokenNot && walk(x.Expr)
		case *query.IsNullExpr:
			return walk(x.Expr)
		case *query.BetweenExpr:
			return walk(x.Expr) && walk(x.Lower) && walk(x.Upper)
		case *query.LikeExpr:
			return x.Escape == nil && walk(x.Expr) && walk(x.Pattern)
		case *query.InExpr:
			if x.Subquery != nil || x.Compare != 0 {
				return false
			}
			if !walk(x.Expr) {
				return false
			}
			for _, item := range x.List {
				if !walk(item) {
					return false
				}
			}
			return true
		}
		return false
	}
	if !walk(e) {
		return 0, false
	}
	return last, true
}
