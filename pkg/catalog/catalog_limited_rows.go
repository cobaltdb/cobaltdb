package catalog

import "github.com/cobaltdb/cobaltdb/pkg/query"

// LimitedRowsPredicate supports UPDATE/DELETE ... ORDER BY ... LIMIT n on a
// table without a primary key, whose rows have no key a WHERE can name: it
// runs the SELECT of the rows the statement picks (every column, the
// statement's WHERE, ORDER BY and LIMIT) and returns a predicate that
// matches rows by their values, at most as many rows of each value as the
// SELECT returned. Rows with equal values cannot be told apart, so any of
// them is as good as another, as in MySQL. The caller puts the predicate
// after the original WHERE in an AND, so only rows that pass it count.
func (c *Catalog) LimitedRowsPredicate(table, alias string, where query.Expression, orderBy []*query.OrderByExpr, limit query.Expression, args []interface{}) (query.Expression, error) {
	tdef, err := c.GetTable(table)
	if err != nil {
		return nil, err
	}
	cols := make([]query.Expression, len(tdef.Columns))
	for i, col := range tdef.Columns {
		cols[i] = &query.Identifier{Name: col.Name}
	}
	_, rows, err := c.Select(&query.SelectStmt{
		Columns: cols,
		From:    &query.TableRef{Name: table, Alias: alias},
		Where:   where,
		OrderBy: orderBy,
		Limit:   limit,
	}, args)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return &query.BooleanLiteral{Value: false}, nil
	}
	remaining := make(map[string]int, len(rows))
	for _, row := range rows {
		remaining[rowKeyForDedup(row)]++
	}
	return &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
		ctx, ok := ev.(*EvalContext)
		if !ok {
			return false, nil
		}
		k := rowKeyForDedup(ctx.Row)
		if remaining[k] > 0 {
			remaining[k]--
			return true, nil
		}
		return false, nil
	}, Stateful: true}, nil
}
