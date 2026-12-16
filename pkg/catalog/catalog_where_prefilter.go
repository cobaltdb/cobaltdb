package catalog

import (
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A grouped aggregate read every row of its table into memory before it
// filtered them by the WHERE clause (getEffectiveTableData): with paged
// trees a GROUP BY over a selective WHERE held the whole table. When the
// WHERE can be evaluated twice without a difference (no subquery, no
// variable assignment, no function with side effects or a varying
// result), the rows are filtered while the table is read, and the groups
// are built without evaluating it again (so its warnings are raised once).

// prefilterUnsafeFunctions have side effects or results that vary between
// evaluations.
var prefilterUnsafeFunctions = map[string]bool{
	"RAND": true, "RAND_RESEED": true, "RAND_SEQ": true, "RANDOM": true, "UUID": true,
	"UUID_SHORT": true, "SYSDATE": true, "SLEEP": true, "GET_LOCK": true, "RELEASE_LOCK": true,
	"RELEASE_ALL_LOCKS": true, "IS_FREE_LOCK": true, "IS_USED_LOCK": true, "LAST_INSERT_ID": true,
	"BENCHMARK": true, "RANDOM_BYTES": true, "NEXTVAL": true, "SETVAL": true,
}

// wherePrefilterSafe reports whether e evaluates the same way however
// often it is evaluated. Unknown node kinds are unsafe.
func (c *Catalog) wherePrefilterSafe(e query.Expression) bool {
	switch x := e.(type) {
	case nil:
		return true
	case *query.Identifier, *query.QualifiedIdentifier, *query.StringLiteral, *query.NumberLiteral,
		*query.BooleanLiteral, *query.NullLiteral, *query.PlaceholderExpr:
		return true
	case *query.AliasExpr:
		return c.wherePrefilterSafe(x.Expr)
	case *query.BinaryExpr:
		return c.wherePrefilterSafe(x.Left) && c.wherePrefilterSafe(x.Right)
	case *query.UnaryExpr:
		return c.wherePrefilterSafe(x.Expr)
	case *query.IsNullExpr:
		return c.wherePrefilterSafe(x.Expr)
	case *query.CastExpr:
		return c.wherePrefilterSafe(x.Expr)
	case *query.BetweenExpr:
		return c.wherePrefilterSafe(x.Expr) && c.wherePrefilterSafe(x.Lower) && c.wherePrefilterSafe(x.Upper)
	case *query.LikeExpr:
		return c.wherePrefilterSafe(x.Expr) && c.wherePrefilterSafe(x.Pattern) && c.wherePrefilterSafe(x.Escape)
	case *query.InExpr:
		if x.Subquery != nil {
			return false
		}
		if !c.wherePrefilterSafe(x.Expr) {
			return false
		}
		for _, item := range x.List {
			if !c.wherePrefilterSafe(item) {
				return false
			}
		}
		return true
	case *query.CaseExpr:
		if !c.wherePrefilterSafe(x.Expr) || !c.wherePrefilterSafe(x.Else) {
			return false
		}
		for _, w := range x.Whens {
			if w == nil || !c.wherePrefilterSafe(w.Condition) || !c.wherePrefilterSafe(w.Result) {
				return false
			}
		}
		return true
	case *query.JSONPathExpr:
		return c.wherePrefilterSafe(x.Column)
	case *query.FunctionCall:
		name := strings.ToUpper(x.Name)
		if prefilterUnsafeFunctions[name] || x.Distinct || x.Filter != nil || len(x.OrderBy) > 0 {
			return false
		}
		if _, stored := c.procedures[RoutineKey(x.Name, true)]; stored {
			return false
		}
		for _, a := range x.Args {
			if !c.wherePrefilterSafe(a) {
				return false
			}
		}
		return true
	}
	return false
}

// effectiveTableDataWhere is getEffectiveTableData keeping only the rows
// where holds (callers checked wherePrefilterSafe).
func (c *Catalog) effectiveTableDataWhere(table *TableDef, where query.Expression, args []interface{}) (map[string][]byte, error) {
	cc := c.newCancelCheck()
	result := make(map[string][]byte)
	trees, err := c.getTableTreesForPartitionWhere(table, "", where, args)
	if err != nil {
		return nil, err
	}
	match := func(valueData []byte) (bool, error) {
		row, live, err := decodeLiveRow(valueData, len(table.Columns))
		if err != nil {
			return false, fmt.Errorf("group by: failed to decode row in table %s: %w", table.Name, err)
		}
		if !live {
			return false, nil
		}
		ok, err := evaluateWhere(c, row, table.Columns, where, args)
		if err != nil {
			return false, fmt.Errorf("group by: failed to evaluate WHERE in table %s: %w", table.Name, err)
		}
		return ok, nil
	}
	pending := map[string]bool{}
	if ts := c.getCurrentTxn(); ts != nil {
		for _, m := range ts.pendingWriteMapsFor(table) {
			for k := range m.keys() {
				pending[k] = true
			}
		}
	}
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return nil, fmt.Errorf("select: failed to scan table %s: %w", table.Name, err)
		}
		for iter.HasNext() {
			if cc.canceled() {
				iter.Close()
				return nil, cc.err()
			}
			k, valueData, err := iter.NextString()
			if err != nil {
				iter.Close()
				return nil, fmt.Errorf("select: failed to read table %s: %w", table.Name, err)
			}
			if pending[k] {
				continue // the transaction's own version is read below
			}
			ok, err := match(valueData)
			if err != nil {
				iter.Close()
				return nil, err
			}
			if ok {
				// A copy: the iterator's values share 16 KiB blocks, and one
				// kept value would keep its whole block (every block, for a
				// WHERE matching rows all over the table).
				result[k] = append([]byte(nil), valueData...)
			}
		}
		iter.Close()
	}
	if ts := c.getCurrentTxn(); ts != nil {
		for _, m := range ts.pendingWriteMapsFor(table) {
			for _, pw := range m.all() {
				k := string(pw.Key)
				ok, err := match(pw.Value)
				if err != nil {
					return nil, err
				}
				if ok {
					result[k] = pw.Value
				} else {
					delete(result, k)
				}
			}
		}
	}
	return result, nil
}
