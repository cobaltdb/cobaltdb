package catalog

import (
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL orders GROUP_CONCAT's rows in a tree whose comparison reads the
// keys from a temporary table's fields (group_concat_key_cmp_with_order):
// it ignores their NULL flags, so a NULL key compares as the zero value
// the field holds (0, '', the zero date or time), and it never reports two
// rows equal, so a row goes before the rows whose keys equal its own (they
// come out in reverse row order). With DISTINCT, a value's first row is
// the one inserted, with its keys; later rows of that value are dropped.

// zeroNullAggregateKeys replaces the NULL keys of each ORDER BY item that
// does not say NULLS FIRST/LAST by the zero value of the item's type, as
// MySQL's GROUP_CONCAT compares them. keys holds len(orderBy) keys per row.
func (c *Catalog) zeroNullAggregateKeys(orderBy []*query.OrderByExpr, keys []interface{}, bad []bool, columns []ColumnDef) {
	n := len(orderBy)
	for k, ob := range orderBy {
		if ob == nil || ob.NullsSpecified {
			continue
		}
		var sample interface{}
		hasNull := false
		for i := k; i < len(keys); i += n {
			if bad[i] {
				continue
			}
			if keys[i] == nil {
				hasNull = true
			} else if sample == nil {
				sample = keys[i]
			}
		}
		if !hasNull || sample == nil {
			continue // all NULL or none: NULL is equal to NULL anyway
		}
		zero := c.groupConcatNullKey(ob.Expr, columns, sample)
		if zero == nil {
			continue
		}
		for i := k; i < len(keys); i += n {
			if !bad[i] && keys[i] == nil {
				keys[i] = zero
			}
		}
	}
}

// groupConcatNullKey is the zero value of expr's type, judged from one of
// its non-NULL values (sample): 0 for numbers, the zero date or time for
// temporal columns and functions, the empty string for other text; nil
// when unknown.
func (c *Catalog) groupConcatNullKey(expr query.Expression, columns []ColumnDef, sample interface{}) interface{} {
	var s string
	switch v := sample.(type) {
	case int64, int, int32, float64, float32, uint64, query.Decimal, bool:
		return int64(0)
	case string:
		s = v
	case StringBox:
		s = v.String()
	case []byte:
		s = string(v)
	default:
		return nil
	}
	switch (&EvalContext{Catalog: c, Columns: columns}).temporalExprBase(expr, s) {
	case "DATE":
		return "0000-00-00"
	case "DATETIME", "TIMESTAMP":
		return "0000-00-00 00:00:00"
	case "TIME":
		return "00:00:00"
	}
	return ""
}

// firstRowPerValue keeps the first row of each value of arg, compared
// under arg's collation, as MySQL's GROUP_CONCAT(DISTINCT ... ORDER BY)
// inserts only a value's first row into its sort tree. Rows where arg is
// NULL are dropped (GROUP_CONCAT skips them) and rows where it fails kept.
func (c *Catalog) firstRowPerValue(arg query.Expression, rows [][]interface{}, columns []ColumnDef, args []interface{}) [][]interface{} {
	if len(rows) < 2 {
		return rows
	}
	fold := foldNone
	if c.foldingCollations.Load() {
		_, fold = (&EvalContext{Catalog: c, Columns: columns}).operandCollation(arg)
	}
	seen := make(map[string]bool, len(rows))
	out := make([][]interface{}, 0, len(rows))
	for _, row := range rows {
		v, err := evaluateExpression(c, row, columns, arg, args)
		if err != nil {
			out = append(out, row) // its error is reported when values are read
			continue
		}
		if v == nil {
			continue
		}
		key := ValueToStringKey(fold.fold(v))
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, row)
	}
	return out
}
