package engine

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// explainConditions classifies the WHERE conjuncts left over by an index
// read of table, as MySQL's EXPLAIN shows them: conjuncts reading only
// columns a secondary index holds (its parts and the primary key's) are
// pushed into the index read ("Using index condition", icp), others are
// evaluated on the rows ("Using where", where). refCol is the column a
// ref read's equality serves (that conjunct is the read itself). filtered
// is MySQL's estimate of the rows the leftover conjuncts keep, in
// percent: the product of each one's selectivity over a column no index
// starts with (= 10%, <> 90%, BETWEEN and LIKE 11.11%, ranges 33.33%,
// IN of n values min(10n, 50)%, IS NULL 10%, IS NOT NULL 90%), at least
// one row of the table.
func (db *DB) explainConditions(table, index string, where query.Expression, refCol string, tableRows int64) (icp, usingWhere bool, filtered float64) {
	t, err := db.catalog.GetTable(table)
	if err != nil {
		return false, where != nil, 100
	}
	held := map[string]bool{}
	secondary := index != catalog.PrimaryKeyAccess
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if idx.Name == index || idx.DisplayName() == index {
			for _, c := range idx.Columns {
				held[strings.ToLower(c)] = true
			}
		}
	}
	for _, c := range t.PrimaryKey {
		held[strings.ToLower(c)] = true
	}
	leading := map[string]bool{}
	for _, idx := range db.catalog.GetTableIndexes(table) {
		if len(idx.Columns) > 0 {
			leading[strings.ToLower(idx.Columns[0])] = true
		}
	}
	if len(t.PrimaryKey) > 0 {
		leading[strings.ToLower(t.PrimaryKey[0])] = true
	}
	filter := 1.0
	for _, cj := range explainConjuncts(where) {
		if refCol != "" && equalityOnColumn(cj, refCol) {
			continue
		}
		cols, ok := conditionColumns(cj)
		inIndex := ok && len(cols) > 0
		for _, c := range cols {
			if !held[strings.ToLower(c)] {
				inIndex = false
			}
		}
		if inIndex && secondary {
			icp = true
			continue
		}
		usingWhere = true
		if col, sel := conditionSelectivity(cj); col != "" && !leading[strings.ToLower(col)] {
			filter *= sel
		}
	}
	if tableRows > 0 && filter < 1/float64(tableRows) {
		filter = 1 / float64(tableRows)
	}
	return icp, usingWhere, filter * 100
}

// explainConjuncts splits a condition at its top-level ANDs.
func explainConjuncts(e query.Expression) []query.Expression {
	if b, ok := e.(*query.BinaryExpr); ok && b.Operator == query.TokenAnd {
		return append(explainConjuncts(b.Left), explainConjuncts(b.Right)...)
	}
	if e == nil {
		return nil
	}
	return []query.Expression{e}
}

// conditionColumns lists the columns a condition reads; false when it
// holds something whose columns are not followed (a subquery).
func conditionColumns(e query.Expression) ([]string, bool) {
	var cols []string
	ok := true
	var walk func(query.Expression)
	walk = func(e query.Expression) {
		switch x := e.(type) {
		case nil:
		case *query.Identifier:
			cols = append(cols, x.Name)
		case *query.QualifiedIdentifier:
			cols = append(cols, x.Column)
		case *query.NumberLiteral, *query.StringLiteral, *query.BooleanLiteral, *query.NullLiteral, *query.PlaceholderExpr:
		case *query.BinaryExpr:
			walk(x.Left)
			walk(x.Right)
		case *query.UnaryExpr:
			walk(x.Expr)
		case *query.FunctionCall:
			for _, a := range x.Args {
				walk(a)
			}
		case *query.InExpr:
			if x.Subquery != nil {
				ok = false
			}
			walk(x.Expr)
			for _, a := range x.List {
				walk(a)
			}
		case *query.BetweenExpr:
			walk(x.Expr)
			walk(x.Lower)
			walk(x.Upper)
		case *query.LikeExpr:
			walk(x.Expr)
			walk(x.Pattern)
			walk(x.Escape)
		case *query.IsNullExpr:
			walk(x.Expr)
		case *query.CastExpr:
			walk(x.Expr)
		default:
			ok = false
		}
	}
	walk(e)
	return cols, ok
}

// conditionSelectivity is the column a condition filters by comparing it
// and MySQL's default selectivity of the comparison; "" when the
// condition is no such comparison (its rows are not estimated).
func conditionSelectivity(e query.Expression) (string, float64) {
	column := func(x query.Expression) string {
		switch c := x.(type) {
		case *query.Identifier:
			return c.Name
		case *query.QualifiedIdentifier:
			return c.Column
		}
		return ""
	}
	switch x := e.(type) {
	case *query.UnaryExpr:
		// NOT of a comparison is the opposite comparison.
		if x.Operator != query.TokenNot {
			return "", 1
		}
		switch y := x.Expr.(type) {
		case *query.BinaryExpr:
			col, sel := conditionSelectivity(y)
			switch y.Operator {
			case query.TokenEq, query.TokenNeq:
				return col, 1 - sel
			case query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
				return col, sel
			}
		case *query.IsNullExpr:
			col, sel := conditionSelectivity(y)
			return col, 1 - sel
		}
	case *query.BinaryExpr:
		col := column(x.Left)
		if col == "" {
			col = column(x.Right)
		}
		if col == "" {
			return "", 1
		}
		switch x.Operator {
		case query.TokenEq, query.TokenNullSafeEq:
			return col, 0.1
		case query.TokenNeq:
			return col, 0.9
		case query.TokenLt, query.TokenLte, query.TokenGt, query.TokenGte:
			return col, 1.0 / 3
		}
	case *query.BetweenExpr:
		if col := column(x.Expr); col != "" && !x.Not {
			return col, 1.0 / 9
		}
	case *query.LikeExpr:
		if col := column(x.Expr); col != "" && !x.Not {
			return col, 1.0 / 9
		}
	case *query.IsNullExpr:
		if col := column(x.Expr); col != "" {
			if x.Not {
				return col, 0.9
			}
			return col, 0.1
		}
	case *query.InExpr:
		col := column(x.Expr)
		if col == "" || x.Not || x.Compare != 0 {
			return "", 1
		}
		if x.Subquery != nil {
			return col, 0.1
		}
		sel := 0.1 * float64(len(x.List))
		if sel > 0.5 {
			sel = 0.5
		}
		return col, sel
	}
	return "", 1
}
