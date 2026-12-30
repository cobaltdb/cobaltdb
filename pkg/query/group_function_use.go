package query

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// errInvalidGroupUse is MySQL's 1111 for an aggregate where none may be.
var errInvalidGroupUse = errors.New("Invalid use of group function") //nolint:staticcheck // MySQL's message (1111)

// groupFunctionUseError checks where one query block uses aggregates and
// window functions, as MySQL does when it resolves the block: an
// aggregate inside another's arguments or in GROUP BY is 1111, a window
// function in GROUP BY, HAVING or an aggregate's arguments 3593 (a
// window function in a window's specification is 3595, checked on the
// tokens by namedWindowError). Subqueries are blocks of their own. Such
// statements failed with unrelated errors ("FUNCTION sum does not
// exist") or ran.
func groupFunctionUseError(stmt *SelectStmt) error {
	for _, col := range stmt.Columns {
		if err := groupUseIn(col, false); err != nil {
			return err
		}
	}
	for _, g := range stmt.GroupBy {
		if err := groupByUse(g); err != nil {
			if name, ok := groupBySelectItem(stmt, g); ok && errors.Is(err, errInvalidGroupUse) {
				// GROUP BY SUM(v) with SUM(v) selected names the select
				// item (MySQL's find_item_in_list): 1056.
				return fmt.Errorf("Can't group on '%s'", name) //nolint:staticcheck // MySQL's message (1056)
			}
			return err
		}
	}
	if stmt.Having != nil {
		if w := windowIn(stmt.Having); w != "" {
			return windowContextError(w)
		}
		if err := groupUseIn(stmt.Having, false); err != nil {
			return err
		}
	}
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			if err := groupUseIn(ob.Expr, false); err != nil {
				return err
			}
		}
	}
	return groupingUseError(stmt)
}

// qualifierPattern matches a column reference's table qualifier.
var qualifierPattern = regexp.MustCompile("(`[^`]*`|[a-z_][a-z0-9_$]*)\\.")

// groupBySelectItem finds the select item a GROUP BY expression equals,
// with case and table qualifiers left out as MySQL's Item::eq compares
// them, and returns its name (alias, else its text).
func groupBySelectItem(stmt *SelectStmt, g Expression) (string, bool) {
	text := func(e Expression) string {
		return qualifierPattern.ReplaceAllString(strings.ToLower(ExprToString(e)), "")
	}
	want := text(g)
	for i, col := range stmt.Columns {
		expr, alias := col, ""
		if ae, ok := col.(*AliasExpr); ok {
			expr, alias = ae.Expr, ae.Alias
		}
		if text(expr) != want {
			continue
		}
		switch {
		case alias != "":
			return alias, true
		case i < len(stmt.ColumnText) && stmt.ColumnText[i] != "":
			return stmt.ColumnText[i], true
		}
		return ExprToString(expr), true
	}
	return "", false
}

// groupingUseError refuses GROUPING() in a block without WITH ROLLUP and
// in WHERE, ON and GROUP BY (1111), as MySQL does.
func groupingUseError(stmt *SelectStmt) error {
	var allowed, refused []Expression
	allowed = append(allowed, stmt.Columns...)
	allowed = append(allowed, stmt.Having)
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			allowed = append(allowed, ob.Expr)
		}
	}
	refused = append(refused, stmt.Where)
	refused = append(refused, stmt.GroupBy...)
	for _, j := range stmt.Joins {
		if j != nil {
			refused = append(refused, j.Condition)
		}
	}
	if !stmt.Rollup {
		refused = append(refused, allowed...)
	}
	for _, e := range refused {
		if groupingIn(e) {
			return errInvalidGroupUse
		}
	}
	return nil
}

func groupingIn(e Expression) bool {
	found := false
	eachBlockNode(e, func(n Expression) bool {
		if fc, ok := n.(*FunctionCall); ok && strings.EqualFold(fc.Name, "GROUPING") {
			found = true
		}
		return !found
	})
	return found
}

func windowContextError(fn string) error {
	return fmt.Errorf("You cannot use the window function '%s' in this context.'", strings.ToLower(fn)) //nolint:staticcheck // MySQL's message (3593), its quote included
}

// isAggregateCall reports whether a call is a group aggregate.
func isAggregateCall(fc *FunctionCall) bool {
	switch strings.ToUpper(fc.Name) {
	case "COUNT", "SUM", "AVG", "GROUP_CONCAT", "JSON_ARRAYAGG", "JSON_OBJECTAGG",
		"STDDEV", "STDDEV_POP", "STDDEV_SAMP", "STD", "VARIANCE", "VAR_POP", "VAR_SAMP",
		"BIT_AND", "BIT_OR", "BIT_XOR", "ST_COLLECT":
		return true
	case "MIN", "MAX":
		return len(fc.Args) == 1
	}
	return false
}

// groupByUse refuses an aggregate (1111) or a window function (3593) in a
// GROUP BY item.
func groupByUse(e Expression) error {
	var err error
	eachBlockNode(e, func(n Expression) bool {
		switch x := n.(type) {
		case *WindowExpr:
			err = windowContextError(x.Function)
		case *FunctionCall:
			if isAggregateCall(x) {
				err = errInvalidGroupUse
			}
		}
		return err == nil
	})
	return err
}

// windowIn names the first window function of e outside subqueries.
func windowIn(e Expression) string {
	name := ""
	eachBlockNode(e, func(n Expression) bool {
		if w, ok := n.(*WindowExpr); ok {
			name = w.Function
			return false
		}
		return true
	})
	return name
}

// groupUseIn refuses an aggregate inside another aggregate's arguments
// (1111) and a window function inside an aggregate's or a window
// function's arguments (3593). A window aggregate may take a group
// aggregate (SUM(SUM(a)) OVER ()).
func groupUseIn(e Expression, inAggregate bool) error {
	var err error
	var walk func(Expression, bool, bool) bool
	walk = func(e Expression, inAgg, inWindow bool) bool {
		switch x := e.(type) {
		case nil:
			return true
		case *FunctionCall:
			if isAggregateCall(x) {
				if inAgg {
					err = errInvalidGroupUse
					return false
				}
				inAgg = true
			}
			for _, a := range x.Args {
				if !walk(a, inAgg, inWindow) {
					return false
				}
			}
			if !walk(x.Filter, inAgg, inWindow) {
				return false
			}
			for _, ob := range x.OrderBy {
				if ob != nil && !walk(ob.Expr, inAgg, inWindow) {
					return false
				}
			}
			return true
		case *WindowExpr:
			if inAgg || inWindow {
				err = windowContextError(x.Function)
				return false
			}
			for _, a := range x.Args {
				if !walk(a, false, true) {
					return false
				}
			}
			return walk(x.Filter, false, true)
		}
		ok := true
		eachChild(e, func(c Expression) bool {
			ok = walk(c, inAgg, inWindow)
			return ok
		})
		return ok
	}
	walk(e, inAggregate, false)
	return err
}

// eachBlockNode calls fn for e and each node below it outside subqueries
// until fn returns false.
func eachBlockNode(e Expression, fn func(Expression) bool) bool {
	if e == nil {
		return true
	}
	if !fn(e) {
		return false
	}
	ok := true
	eachChild(e, func(c Expression) bool {
		ok = eachBlockNode(c, fn)
		return ok
	})
	return ok
}

// eachChild calls fn for the direct children of e that belong to e's
// query block (not subqueries), until fn returns false. Node kinds it
// does not know have no children here.
func eachChild(e Expression, fn func(Expression) bool) {
	visit := func(list ...Expression) bool {
		for _, c := range list {
			if c != nil && !fn(c) {
				return false
			}
		}
		return true
	}
	switch x := e.(type) {
	case *BinaryExpr:
		visit(x.Left, x.Right)
	case *UnaryExpr:
		visit(x.Expr)
	case *FunctionCall:
		if !visit(x.Args...) || !visit(x.Filter) {
			return
		}
		for _, ob := range x.OrderBy {
			if ob != nil && !visit(ob.Expr) {
				return
			}
		}
	case *WindowExpr:
		if !visit(x.Args...) || !visit(x.Filter) || !visit(x.PartitionBy...) {
			return
		}
		for _, ob := range x.OrderBy {
			if ob != nil && !visit(ob.Expr) {
				return
			}
		}
		if x.Frame != nil {
			for _, b := range []*WindowFrameBound{x.Frame.Start, x.Frame.End} {
				if b != nil && b.Param != nil && !visit(b.Param) {
					return
				}
			}
		}
	case *IntervalExpr:
		visit(x.Value)
	case *UserVarAssign:
		visit(x.Value)
	case *JSONContainsExpr:
		visit(x.Column, x.Value)
	case *MatchExpr:
		if visit(x.Columns...) {
			visit(x.Pattern)
		}
	case *RowExpr:
		visit(x.Items...)
	case *InExpr:
		if visit(x.Expr) && x.Subquery == nil {
			visit(x.List...)
		}
	case *BetweenExpr:
		visit(x.Expr, x.Lower, x.Upper)
	case *LikeExpr:
		visit(x.Expr, x.Pattern, x.Escape)
	case *IsNullExpr:
		visit(x.Expr)
	case *CastExpr:
		visit(x.Expr)
	case *CaseExpr:
		if !visit(x.Expr) {
			return
		}
		for _, w := range x.Whens {
			if !visit(w.Condition, w.Result) {
				return
			}
		}
		visit(x.Else)
	case *AliasExpr:
		visit(x.Expr)
	case *JSONPathExpr:
		visit(x.Column)
	}
}

// EachBlockNode calls fn for e and each node below it that belongs to e's
// query block (subqueries are not entered), until fn returns false.
func EachBlockNode(e Expression, fn func(Expression) bool) {
	eachBlockNode(e, fn)
}
