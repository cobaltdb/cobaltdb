package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SUM, AVG and the statistical aggregates read an ENUM argument as its
// position and a SET argument as its bit mask, as MySQL does (SUM of
// ENUM('a','b','c') values 'a', 'c', 'b' is 6). They read the value's
// text, which counts as 0, so every such aggregate was 0.

// numericAggregates are the aggregates whose argument is a number.
var numericAggregates = map[string]bool{
	"SUM": true, "AVG": true, "STD": true, "STDDEV": true, "STDDEV_POP": true,
	"STDDEV_SAMP": true, "VARIANCE": true, "VAR_POP": true, "VAR_SAMP": true,
	// BIT_OR(date_col) ORs the YYYYMMDD numbers (it read 2024 from the
	// text) and BIT_AND(enum_col) the positions.
	"BIT_AND": true, "BIT_OR": true, "BIT_XOR": true,
}

// enumAggregatesAsNumbers rewrites an ENUM or SET column argument of a
// numeric aggregate (plain or OVER a window) to `col + 0`, which the
// expression evaluator reads as the position or bit mask. The statement
// is copied before it is changed (it may be cached).
func (c *Catalog) enumAggregatesAsNumbers(stmt *query.SelectStmt) *query.SelectStmt {
	if stmt == nil || !hasNumericAggregateOfColumn(stmt) {
		return stmt
	}
	sources := map[string]*TableDef{}
	add := func(r *query.TableRef) {
		if r == nil || r.Subquery != nil || r.SubqueryStmt != nil || r.JoinGroup != nil || r.JSONTable != nil {
			return
		}
		if _, isCTE := c.lookupCTEResult(r.Name); isCTE {
			return
		}
		def, err := c.getTableLocked(r.Name)
		if err != nil {
			return
		}
		name := r.Alias
		if name == "" {
			name = r.Name
		}
		sources[strings.ToLower(name)] = def
	}
	add(stmt.From)
	for _, j := range stmt.Joins {
		if j != nil {
			add(j.Table)
		}
	}
	numericColumn := func(def *TableDef, name string) bool {
		for i := range def.Columns {
			col := &def.Columns[i]
			if strings.EqualFold(col.Name, name) {
				// ENUM/SET (position, bit mask) and DATE/DATETIME/
				// TIMESTAMP/TIME columns (their numbers: SUM of DATEs adds
				// YYYYMMDD values; it failed with "cannot add non-numeric
				// values").
				return enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil || temporalSQLType(col.SQLType)
			}
		}
		return false
	}
	isEnumRef := func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.Identifier:
			for _, def := range sources {
				if numericColumn(def, x.Name) {
					return true
				}
			}
		case *query.QualifiedIdentifier:
			if def, ok := sources[strings.ToLower(x.Table)]; ok {
				return numericColumn(def, x.Column)
			}
		}
		return false
	}
	isTemporalRef := func(e query.Expression) bool {
		col := func(def *TableDef, name string) bool {
			for i := range def.Columns {
				if strings.EqualFold(def.Columns[i].Name, name) {
					return temporalSQLType(def.Columns[i].SQLType)
				}
			}
			return false
		}
		switch x := e.(type) {
		case *query.Identifier:
			for _, def := range sources {
				if col(def, x.Name) {
					return true
				}
			}
		case *query.QualifiedIdentifier:
			if def, ok := sources[strings.ToLower(x.Table)]; ok {
				return col(def, x.Column)
			}
		}
		return false
	}
	// isTemporalExpr reports a DATE/DATETIME/TIME expression that is no
	// column (DATE(d), d + INTERVAL 1 DAY, GREATEST(d, 5)): numeric
	// aggregates add its number too, as MySQL does (SUM(DATE(d)) adds
	// YYYYMMDD values; it read the year).
	var isTemporalExpr func(e query.Expression, distinct bool) bool
	isTemporalExpr = func(e query.Expression, distinct bool) bool {
		switch x := e.(type) {
		case *query.FunctionCall:
			switch strings.ToUpper(x.Name) {
			case "GREATEST", "LEAST", "COALESCE", "IFNULL":
				if distinct {
					// A DISTINCT aggregate stores their value as text,
					// read by its leading number: SUM(DISTINCT
					// GREATEST(d, d)) adds years, as in MySQL.
					return false
				}
			}
			switch strings.ToUpper(x.Name) {
			case "GREATEST", "LEAST":
				// A temporal argument makes them compare dates, and
				// in number contexts they are the date's number
				// (SUM(GREATEST(d, 'abc'))).
				for _, a := range x.Args {
					if isTemporalRef(a) || isTemporalExpr(a, false) {
						return true
					}
				}
				return false
			case "COALESCE", "IFNULL":
				// COALESCE(d, d2) of temporal values only is temporal.
				for _, a := range x.Args {
					if _, null := a.(*query.NullLiteral); !null && !isTemporalRef(a) && !isTemporalExpr(a, false) {
						return false
					}
				}
				return len(x.Args) > 0
			case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE":
				if stringDateArithmetic(x) {
					// A string first argument makes the result a string,
					// whose number MySQL still reads as a date-time:
					// AVG(DATE_ADD('2024-02-29 10:00:00', INTERVAL a HOUR)).
					return !distinct
				}
			}
		case *query.CastExpr, *query.BinaryExpr:
		default:
			return false
		}
		if temporalExprTyper == nil {
			return false
		}
		t := strings.ToUpper(temporalExprTyper(e, func(q, name string) string {
			for alias, def := range sources {
				if q != "" && !strings.EqualFold(alias, q) {
					continue
				}
				if i := def.GetColumnIndex(name); i >= 0 {
					return def.Columns[i].SQLType
				}
			}
			return ""
		}))
		return strings.HasPrefix(t, "DATE") || strings.HasPrefix(t, "TIME")
	}
	asNumber := func(e query.Expression) query.Expression {
		if _, lit := query.IsHexLiteral(e); lit {
			// A hex literal is its number: SUM(0x41) adds 65, AVG(0x41)
			// is 65.0000.
			return &query.BinaryExpr{Left: e, Operator: query.TokenPlus, Right: &query.NumberLiteral{Value: 0, Raw: "0"}}
		}
		if query.HexValued(e) {
			// An IF/CASE choosing one is a binary string, a DOUBLE.
			return &query.BinaryExpr{Left: e, Operator: query.TokenPlus, Right: &query.NumberLiteral{Value: 0, Raw: "0e0"}}
		}
		if fc, ok := e.(*query.FunctionCall); ok && stringDateArithmetic(fc) {
			// A string result is a DOUBLE in number contexts: AVG of it
			// is 20240229116666.668.
			return &query.BinaryExpr{Left: e, Operator: query.TokenPlus, Right: &query.NumberLiteral{Value: 0, Raw: "0e0"}}
		}
		return &query.BinaryExpr{Left: e, Operator: query.TokenPlus, Right: &query.NumberLiteral{Value: 0, Raw: "0"}}
	}
	// rewrite walks e; with apply false it only reports whether a rewrite
	// is needed.
	var rewrite func(e query.Expression, apply bool) bool
	nested := 0 // inside a subquery: only aggregates of this statement's rows
	rewrite = func(e query.Expression, apply bool) bool {
		found := false
		visit := func(child query.Expression) {
			if rewrite(child, apply) {
				found = true
			}
		}
		switch x := e.(type) {
		case *query.SubqueryExpr:
			// (SELECT SUM(t1.d) FROM t2 ...) aggregates this statement
			// (markNestedOuterAggregates): its argument is read the same.
			if x.Query != nil && nested < 8 {
				nested++
				for _, col := range x.Query.Columns {
					visit(col)
				}
				nested--
			}
			return found
		case *query.FunctionCall:
			if nested > 0 && !x.OuterAggregate {
				for _, a := range x.Args {
					visit(a)
				}
				return found
			}
			if len(x.Args) == 1 && numericAggregates[strings.ToUpper(x.Name)] && (isEnumRef(x.Args[0]) || isTemporalExpr(x.Args[0], x.Distinct) || !x.Distinct && query.HexValued(x.Args[0])) {
				if apply {
					x.Args[0] = asNumber(x.Args[0])
				}
				return true
			}
			for _, a := range x.Args {
				visit(a)
			}
		case *query.WindowExpr:
			if nested == 0 && len(x.Args) == 1 && numericAggregates[strings.ToUpper(x.Function)] && (isEnumRef(x.Args[0]) || isTemporalExpr(x.Args[0], false) || query.HexValued(x.Args[0])) {
				if apply {
					x.Args[0] = asNumber(x.Args[0])
				}
				return true
			}
		case *query.BinaryExpr:
			_, li := x.Left.(*query.IntervalExpr)
			_, ri := x.Right.(*query.IntervalExpr)
			if arithmeticOperator(x.Operator) && !li && !ri {
				// MAX(d) + 0: the extreme of a DATE/DATETIME/TIME column
				// in arithmetic is its number (MAX(d + 0) orders the same;
				// MAX(d) + INTERVAL 1 DAY stays date arithmetic).
				for _, side := range []query.Expression{x.Left, x.Right} {
					if fc, ok := side.(*query.FunctionCall); ok && len(fc.Args) == 1 && extremeAggregates[strings.ToUpper(fc.Name)] && isTemporalRef(fc.Args[0]) {
						if apply {
							fc.Args[0] = asNumber(fc.Args[0])
						}
						found = true
					}
				}
			}
			visit(x.Left)
			visit(x.Right)
		case *query.UnaryExpr:
			visit(x.Expr)
		case *query.CastExpr:
			visit(x.Expr)
		case *query.AliasExpr:
			visit(x.Expr)
		case *query.CaseExpr:
			visit(x.Expr)
			for _, w := range x.Whens {
				if w != nil {
					visit(w.Condition)
					visit(w.Result)
				}
			}
			visit(x.Else)
		}
		return found
	}
	walkStmt := func(s *query.SelectStmt, apply bool) bool {
		found := false
		for _, col := range s.Columns {
			if rewrite(col, apply) {
				found = true
			}
		}
		if s.Having != nil && rewrite(s.Having, apply) {
			found = true
		}
		for _, ob := range s.OrderBy {
			if ob != nil && rewrite(ob.Expr, apply) {
				found = true
			}
		}
		return found
	}
	if !walkStmt(stmt, false) {
		return stmt
	}
	clone, ok := query.CloneStatement(stmt).(*query.SelectStmt)
	if !ok {
		return stmt
	}
	walkStmt(clone, true)
	return clone
}

// extremeAggregates keep their argument's type (MIN/MAX of a DATE is a
// DATE).
var extremeAggregates = map[string]bool{"MIN": true, "MAX": true, "ANY_VALUE": true}

// arithmeticOperator reports + - * / %.
func arithmeticOperator(op query.TokenType) bool {
	switch op {
	case query.TokenPlus, query.TokenMinus, query.TokenStar, query.TokenSlash, query.TokenPercent:
		return true
	}
	return false
}

// temporalSQLType reports a DATE, DATETIME, TIMESTAMP or TIME declared
// type.
func temporalSQLType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(t, "( "); i >= 0 {
		t = t[:i]
	}
	switch t {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		return true
	}
	return false
}

// hasNumericAggregateOfColumn reports whether a numeric aggregate (plain
// or windowed) of a bare column appears in the select list, HAVING or
// ORDER BY: the cheap check before enumAggregatesAsNumbers looks columns
// up.
func hasNumericAggregateOfColumn(stmt *query.SelectStmt) bool {
	var visit func(e query.Expression) bool
	isColumn := func(e query.Expression) bool {
		switch e.(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			return true
		case *query.FunctionCall, *query.CastExpr, *query.BinaryExpr:
			return temporalExprTyper != nil || query.HexValued(e) // maybe a temporal expression
		}
		return query.HexValued(e)
	}
	visit = func(e query.Expression) bool {
		switch x := e.(type) {
		case *query.SubqueryExpr:
			if x.Query != nil && x.Query.OuterAggregates {
				for _, col := range x.Query.Columns {
					if visit(col) {
						return true
					}
				}
			}
		case *query.FunctionCall:
			if len(x.Args) == 1 && numericAggregates[strings.ToUpper(x.Name)] && isColumn(x.Args[0]) {
				return true
			}
			for _, a := range x.Args {
				if visit(a) {
					return true
				}
			}
		case *query.WindowExpr:
			return len(x.Args) == 1 && numericAggregates[strings.ToUpper(x.Function)] && isColumn(x.Args[0])
		case *query.BinaryExpr:
			if arithmeticOperator(x.Operator) {
				for _, side := range []query.Expression{x.Left, x.Right} {
					if fc, ok := side.(*query.FunctionCall); ok && len(fc.Args) == 1 && extremeAggregates[strings.ToUpper(fc.Name)] && isColumn(fc.Args[0]) {
						return true
					}
				}
			}
			return visit(x.Left) || visit(x.Right)
		case *query.UnaryExpr:
			return visit(x.Expr)
		case *query.CastExpr:
			return visit(x.Expr)
		case *query.AliasExpr:
			return visit(x.Expr)
		case *query.CaseExpr:
			if visit(x.Expr) || visit(x.Else) {
				return true
			}
			for _, w := range x.Whens {
				if w != nil && (visit(w.Condition) || visit(w.Result)) {
					return true
				}
			}
		}
		return false
	}
	for _, col := range stmt.Columns {
		if visit(col) {
			return true
		}
	}
	if stmt.Having != nil && visit(stmt.Having) {
		return true
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil && visit(ob.Expr) {
			return true
		}
	}
	return false
}

// stringDateArithmetic reports DATE_ADD/DATE_SUB/ADDDATE/SUBDATE of a
// string literal, whose result MySQL types as a string.
func stringDateArithmetic(fc *query.FunctionCall) bool {
	switch strings.ToUpper(fc.Name) {
	case "DATE_ADD", "DATE_SUB", "ADDDATE", "SUBDATE":
	default:
		return false
	}
	if len(fc.Args) == 0 {
		return false
	}
	lit, ok := fc.Args[0].(*query.StringLiteral)
	return ok && !lit.Hex
}
