package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// checkConstantRegexpCharsets returns MySQL's 3995 for a regular
// expression call of a SELECT without FROM whose subject and pattern are
// a binary and a character string, also when the call never runs (a
// MAKE_SET bit not set, a NULL argument before it, a CASE branch not
// taken): MySQL refuses it when it resolves the statement, while
// evaluation checks only the calls it reaches. Statements reading tables
// are left to evaluation, where columns are resolved. MySQL sessions
// only.
func (c *Catalog) checkConstantRegexpCharsets(stmt *query.SelectStmt) error {
	if stmt == nil || stmt.From != nil || len(stmt.Joins) > 0 || !updateSetSequential() {
		return nil
	}
	ctx := &EvalContext{Catalog: c}
	var walk func(e query.Expression) error
	walk = func(e query.Expression) error {
		var kids []query.Expression
		switch x := e.(type) {
		case *query.FunctionCall:
			if err := query.RegexpCharsetMismatch(x.Name, x.Args, ctx); err != nil {
				return err
			}
			kids = x.Args
		case *query.AliasExpr:
			kids = []query.Expression{x.Expr}
		case *query.BinaryExpr:
			kids = []query.Expression{x.Left, x.Right}
		case *query.UnaryExpr:
			kids = []query.Expression{x.Expr}
		case *query.CastExpr:
			kids = []query.Expression{x.Expr}
		case *query.IsNullExpr:
			kids = []query.Expression{x.Expr}
		case *query.BetweenExpr:
			kids = []query.Expression{x.Expr, x.Lower, x.Upper}
		case *query.LikeExpr:
			kids = []query.Expression{x.Expr, x.Pattern, x.Escape}
		case *query.InExpr:
			kids = []query.Expression{x.Expr}
			if x.Subquery == nil {
				kids = append(kids, x.List...)
			} else if err := c.checkConstantRegexpCharsets(x.Subquery); err != nil {
				return err
			}
		case *query.SubqueryExpr:
			return c.checkConstantRegexpCharsets(x.Query) // one without FROM
		case *query.ExistsExpr:
			return c.checkConstantRegexpCharsets(x.Subquery)
		case *query.RowExpr:
			kids = x.Items
		case *query.CaseExpr:
			kids = []query.Expression{x.Expr, x.Else}
			for _, w := range x.Whens {
				kids = append(kids, w.Condition, w.Result)
			}
		}
		for _, k := range kids {
			if k == nil {
				continue
			}
			if err := walk(k); err != nil {
				return err
			}
		}
		return nil
	}
	items := append([]query.Expression{stmt.Where, stmt.Having}, stmt.Columns...)
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			items = append(items, ob.Expr)
		}
	}
	for _, item := range items {
		if item == nil {
			continue
		}
		if err := walk(item); err != nil {
			return err
		}
	}
	return nil
}
