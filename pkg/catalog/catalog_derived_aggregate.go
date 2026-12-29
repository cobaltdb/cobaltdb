package catalog

import (
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Streamed aggregates over a derived result. An outer query aggregating a
// derived table (SELECT SUM(x.n) FROM (SELECT k, COUNT(*) n ... GROUP BY
// k) x, or MAX over a view) held every derived row until
// applyOuterQueryAggregates grouped them. When each item is a plain
// COUNT/SUM/AVG/MIN/MAX call (no DISTINCT, FILTER or ORDER BY) or an
// expression without aggregates, and nothing reads the groups' rows
// afterwards (no HAVING, ORDER BY or DISTINCT), the rows are folded into
// their groups as the derived batches come (streamOuterQuery): each group
// keeps its first row (for the other items) and an accumulator per
// aggregate, computed by computeViewAggregateValue's rules in row order,
// so results, float sums included, are those of the held pass.

// outerFoldCall returns col's aggregate call when streamed outer
// aggregation folds it (aliased or not), else nil.
func outerFoldCall(col query.Expression) *query.FunctionCall {
	if ae, ok := col.(*query.AliasExpr); ok {
		col = ae.Expr
	}
	fc, ok := col.(*query.FunctionCall)
	if !ok || !isAggregateCall(fc) || fc.Distinct || fc.Filter != nil || len(fc.OrderBy) > 0 || len(fc.Args) > 1 {
		return nil
	}
	switch toUpperFast(fc.Name) {
	case "COUNT", "SUM", "AVG", "MIN", "MAX":
	default:
		return nil
	}
	if len(fc.Args) == 1 && exprHasAggregate(fc.Args[0]) {
		return nil
	}
	return fc
}

// outerAggregateColumnNames names an aggregating outer query's result
// columns as MySQL does.
func outerAggregateColumnNames(stmt *query.SelectStmt) []string {
	returnCols := make([]string, len(stmt.Columns))
	for i, col := range stmt.Columns {
		aliasName := ""
		actual := col
		if ae, ok := col.(*query.AliasExpr); ok {
			aliasName = ae.Alias
			actual = ae.Expr
		}
		if aliasName != "" {
			returnCols[i] = aliasName
		} else if fc, ok := actual.(*query.FunctionCall); ok {
			fn := toUpperFast(fc.Name)
			_, star := firstArg(fc).(*query.StarExpr)
			if len(fc.Args) > 0 && !star {
				returnCols[i] = fn + "()"
			} else {
				returnCols[i] = fn + "(*)"
			}
		} else if id, ok := actual.(*query.Identifier); ok {
			returnCols[i] = id.Name
		} else if qi, ok := actual.(*query.QualifiedIdentifier); ok {
			// p.id_product is named id_product, as MySQL names it
			// (PrestaShop read the rows by that name).
			returnCols[i] = qi.Column
		} else {
			returnCols[i] = "col" + strconv.Itoa(i)
		}
	}
	return returnCols
}

// outerGroupKey is the key of row's group under stmt's GROUP BY.
func (cat *Catalog) outerGroupKey(stmt *query.SelectStmt, row []interface{}, columns []ColumnDef, args []interface{}) string {
	var key strings.Builder
	for _, gb := range stmt.GroupBy {
		part := "<nil>"
		if val, err := evaluateExpression(cat, row, columns, gb, args); err == nil {
			part = ValueToStringKey(cat.groupValue(groupBySpec{index: -1, expr: gb}, columns, val))
		}
		// Length-prefix each component: raw "|" concatenation was
		// ambiguous — ('x|y','z') and ('x','y|z') both keyed as
		// "x|y|z" and merged into one group.
		key.WriteString(strconv.Itoa(len(part)))
		key.WriteString(":")
		key.WriteString(part)
	}
	return key.String()
}

// outerLimitOffset applies an aggregating outer query's OFFSET and LIMIT.
func outerLimitOffset(stmt *query.SelectStmt, resultRows [][]interface{}, args []interface{}) [][]interface{} {
	if stmt.Offset != nil {
		offsetVal, err := EvalExpression(stmt.Offset, args)
		if err == nil {
			if f, ok := toFloat64(offsetVal); ok {
				offset := int(f)
				if offset >= len(resultRows) {
					resultRows = nil
				} else if offset > 0 {
					resultRows = resultRows[offset:]
				}
			}
		}
	}
	if stmt.Limit != nil {
		limitVal, err := EvalExpression(stmt.Limit, args)
		if err == nil {
			if f, ok := toFloat64(limitVal); ok {
				limit := int(f)
				if limit >= 0 && limit <= len(resultRows) {
					resultRows = resultRows[:limit]
				}
			}
		}
	}
	return resultRows
}

// outerItem is one select item of a streamed outer aggregation.
type outerItem struct {
	fc     *query.FunctionCall // nil: read from the group's first row
	expr   query.Expression    // the item without its alias
	fn     string
	star   bool // COUNT(*), COUNT()
	approx bool
	quiet  *quietArg
	scale  int
	hasDec bool
	round  bool // the argument is added rounded to scale (derivedGroupRounds)
	fold   foldKind
}

// outerAcc is one aggregate's state in a group.
type outerAcc struct {
	n   int64
	sum sumAccumulator
	ext interface{} // MIN/MAX so far, detached
}

// outerGroup is a group of a streamed outer aggregation.
type outerGroup struct {
	first []interface{} // detached; nil before a row
	accs  []outerAcc
}

// outerFolder folds derived rows into an outer query's groups.
type outerFolder struct {
	cat     *Catalog
	stmt    *query.SelectStmt
	args    []interface{}
	columns []ColumnDef
	items   []outerItem
	keep    bool // a non-aggregate item reads the first row
	groups  map[string]*outerGroup
	order   []string
}

// derivedGroupRounds reports a GROUP BY over a derived result that MySQL
// groups in a temporary table (no DISTINCT aggregate, GROUP_CONCAT or
// WITH ROLLUP), whose SUM/AVG arguments are added rounded to their scale
// (roundedGroupArguments).
func derivedGroupRounds(stmt *query.SelectStmt) bool {
	if _, rollupLevel := rollupSortGroups(stmt); rollupLevel || stmt.Rollup {
		return false
	}
	return len(stmt.GroupBy) > 0 && !sortBasedAggregates(stmt)
}

func (cat *Catalog) newOuterFolder(stmt *query.SelectStmt, columns []ColumnDef, args []interface{}) *outerFolder {
	f := &outerFolder{cat: cat, stmt: stmt, args: args, columns: columns, groups: make(map[string]*outerGroup)}
	f.items = make([]outerItem, len(stmt.Columns))
	round := derivedGroupRounds(stmt)
	for i, col := range stmt.Columns {
		it := &f.items[i]
		it.expr = col
		if ae, ok := col.(*query.AliasExpr); ok {
			it.expr = ae.Expr
		}
		it.fc = outerFoldCall(col)
		if it.fc == nil {
			f.keep = true
			continue
		}
		it.fn = toUpperFast(it.fc.Name)
		_, star := firstArg(it.fc).(*query.StarExpr)
		it.star = len(it.fc.Args) == 0 || star
		switch it.fn {
		case "SUM", "AVG":
			it.approx = cat.approxAggregateArg(it.fc, columns)
			it.quiet = cat.quietFnArg(it.fc, columns)
			if len(it.fc.Args) > 0 && (it.fn == "AVG" || round) {
				it.scale, it.hasDec = cat.aggregateArgScale(it.fc.Args[0], columns)
			}
			it.round = round
		case "MIN", "MAX":
			it.fold = cat.argFolds(it.fc, columns)
		}
	}
	if len(stmt.GroupBy) == 0 {
		f.group("") // one group, rows or not
	}
	return f
}

// group returns key's group, made when new.
func (f *outerFolder) group(key string) *outerGroup {
	g := f.groups[key]
	if g != nil {
		return g
	}
	g = &outerGroup{accs: make([]outerAcc, len(f.items))}
	for i, it := range f.items {
		g.accs[i].sum = sumAccumulator{approx: it.approx, declScale: it.scale, hasDecl: it.hasDec, roundArg: it.round, quiet: it.quiet}
	}
	f.groups[key] = g
	f.order = append(f.order, key)
	return g
}

// add folds row, which the outer WHERE holds for, into its group.
func (f *outerFolder) add(row []interface{}) {
	key := ""
	if len(f.stmt.GroupBy) > 0 {
		key = f.cat.outerGroupKey(f.stmt, row, f.columns, f.args)
	}
	g := f.group(key)
	if g.first == nil && f.keep {
		g.first = detachRowWithin(row, nil, key)
	}
	for i := range f.items {
		it := &f.items[i]
		if it.fc == nil {
			continue
		}
		acc := &g.accs[i]
		if it.fn == "COUNT" && it.star {
			acc.n++
			continue
		}
		if len(it.fc.Args) == 0 {
			continue
		}
		// As computeViewAggregateValue reads each row.
		val, err := evaluateExpression(f.cat, row, f.columns, it.fc.Args[0], f.args)
		if err != nil || val == nil {
			continue
		}
		switch it.fn {
		case "COUNT":
			acc.n++
		case "SUM":
			acc.sum.add(val)
		case "AVG":
			if _, ok := toFloat64(quietArithmeticOperand(val)); ok {
				acc.sum.add(val)
				acc.n++
			}
		case "MIN":
			if acc.ext == nil || minMaxCompare(it.fold, val, acc.ext) < 0 {
				acc.ext = detachValue(val)
			}
		case "MAX":
			if acc.ext == nil || minMaxCompare(it.fold, val, acc.ext) > 0 {
				acc.ext = detachValue(val)
			}
		}
	}
}

// rows returns the groups' result rows in first-appearance order, after
// OFFSET and LIMIT.
func (f *outerFolder) rows() [][]interface{} {
	out := make([][]interface{}, 0, len(f.order))
	for _, key := range f.order {
		g := f.groups[key]
		delete(f.groups, key)
		row := make([]interface{}, len(f.items))
		for i := range f.items {
			it := &f.items[i]
			acc := &g.accs[i]
			switch it.fn {
			case "":
				// Non-aggregate items read the group's first row; with no
				// rows every column is NULL and constants keep their value.
				src := g.first
				if src == nil {
					src = make([]interface{}, len(f.columns))
				}
				if v, err := evaluateExpression(f.cat, src, f.columns, it.expr, f.args); err == nil {
					row[i] = v
				}
			case "COUNT":
				row[i] = acc.n
			case "SUM":
				row[i] = acc.sum.result()
			case "AVG":
				row[i] = acc.sum.average(acc.n)
			default:
				row[i] = acc.ext
			}
		}
		out = append(out, row)
	}
	return outerLimitOffset(f.stmt, out, f.args)
}
