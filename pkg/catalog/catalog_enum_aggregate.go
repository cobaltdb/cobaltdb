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
}

// enumAggregatesAsNumbers rewrites an ENUM or SET column argument of a
// numeric aggregate (plain or OVER a window) to `col + 0`, which the
// expression evaluator reads as the position or bit mask. The statement
// is copied before it is changed (it may be cached).
func (c *Catalog) enumAggregatesAsNumbers(stmt *query.SelectStmt) *query.SelectStmt {
	if !c.enumColumns.Load() || stmt == nil || stmt.From == nil {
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
	if len(sources) == 0 {
		return stmt
	}
	numericColumn := func(def *TableDef, name string) bool {
		for i := range def.Columns {
			col := &def.Columns[i]
			if strings.EqualFold(col.Name, name) {
				return enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil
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
	asNumber := func(e query.Expression) query.Expression {
		return &query.BinaryExpr{Left: e, Operator: query.TokenPlus, Right: &query.NumberLiteral{Value: 0, Raw: "0"}}
	}
	// rewrite walks e; with apply false it only reports whether a rewrite
	// is needed.
	var rewrite func(e query.Expression, apply bool) bool
	rewrite = func(e query.Expression, apply bool) bool {
		found := false
		visit := func(child query.Expression) {
			if rewrite(child, apply) {
				found = true
			}
		}
		switch x := e.(type) {
		case *query.FunctionCall:
			if len(x.Args) == 1 && numericAggregates[strings.ToUpper(x.Name)] && isEnumRef(x.Args[0]) {
				if apply {
					x.Args[0] = asNumber(x.Args[0])
				}
				return true
			}
			for _, a := range x.Args {
				visit(a)
			}
		case *query.WindowExpr:
			if len(x.Args) == 1 && numericAggregates[strings.ToUpper(x.Function)] && isEnumRef(x.Args[0]) {
				if apply {
					x.Args[0] = asNumber(x.Args[0])
				}
				return true
			}
		case *query.BinaryExpr:
			visit(x.Left)
			visit(x.Right)
		case *query.UnaryExpr:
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
