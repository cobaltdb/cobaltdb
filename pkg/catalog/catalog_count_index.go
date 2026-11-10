package catalog

import (
	"sort"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Index-only COUNT(*). Laravel's paginator runs `SELECT COUNT(*) AS
// aggregate FROM t WHERE company_id = ? AND deleted_at IS NULL` on every
// page; with an index (company_id, deleted_at) the count read and decoded
// each matching row (22 ms for 17,000). When every top-level conjunct is an
// equality (or IS NULL) on a leading column of one index, the index entries
// in that prefix are the matching rows, so they are counted without
// reading the table. Only exact matches qualify: a string for a text
// column, an integer for an integer column, no temporal column (a date
// equals its midnight date-time, which has another key), no RLS and no
// pending writes of the transaction (checked by the caller).

func (c *Catalog) indexOnlyCount(table *TableDef, where query.Expression, args []interface{}, alias string) (int64, bool) {
	if c.enableRLS || where == nil {
		return 0, false
	}
	where = unqualifyIndexExpr(where, table.Name, []string{alias})
	type cond struct {
		value  interface{}
		isNull bool
	}
	conds := map[string]cond{}
	for _, cj := range andConjuncts(where) {
		switch e := cj.(type) {
		case *query.IsNullExpr:
			id, ok := e.Expr.(*query.Identifier)
			if !ok || e.Not {
				return 0, false
			}
			conds[strings.ToLower(id.Name)] = cond{isNull: true}
		case *query.BinaryExpr:
			if e.Operator != query.TokenEq {
				return 0, false
			}
			id, ok := e.Left.(*query.Identifier)
			valExpr := e.Right
			if !ok {
				if id, ok = e.Right.(*query.Identifier); !ok {
					return 0, false
				}
				valExpr = e.Left
			}
			col := columnByName(table, id.Name)
			if col == nil || isTemporalSQLType(col.SQLType) || enumValues(col.SQLType) != nil || setValues(col.SQLType) != nil {
				return 0, false
			}
			v := c.extractLiteralValue(valExpr, args)
			switch col.Type {
			case "TEXT":
				if _, isStr := v.(string); !isStr {
					return 0, false
				}
			case "INTEGER":
				if _, isInt := v.(int64); !isInt {
					if f, isF := v.(float64); !isF || f != float64(int64(f)) {
						return 0, false
					}
					v = int64(v.(float64))
				}
			default:
				return 0, false
			}
			if _, dup := conds[strings.ToLower(id.Name)]; dup {
				return 0, false
			}
			conds[strings.ToLower(id.Name)] = cond{value: v}
		default:
			return 0, false
		}
	}
	if len(conds) == 0 {
		return 0, false
	}
	names := make([]string, 0, 4)
	for name, idx := range c.indexes {
		if idx.TableName == table.Name && idx.Status == IndexActive && len(idx.Columns) >= len(conds) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		idx := c.indexes[name]
		ok := true
		for _, ic := range idx.Columns[:len(conds)] {
			cd, fixed := conds[strings.ToLower(ic)]
			if !fixed || !indexServesColumn(table, idx, ic) || query.IsFunctionalKeyPart(ic) {
				ok = false
				break
			}
			if cd.isNull && !indexHoldsNulls(idx) {
				ok = false
				break
			}
		}
		// Every matching row needs an entry: rows with a NULL in a later
		// column are only there in an index that holds them.
		if !ok || (len(conds) < len(idx.Columns) && !indexHoldsNulls(idx) && !columnsNotNull(table, idx.Columns[len(conds):])) {
			continue
		}
		if len(idx.Columns) == 1 && idx.Unique {
			continue // its key is the value alone; COUNT is 0 or 1, rare
		}
		tree, isRanged := c.indexTrees[name].(interface {
			KeysInRange(start, end []byte, limit int) ([]string, bool, error)
			Get(key []byte) ([]byte, error)
		})
		if !isRanged {
			continue
		}
		parts := make([]string, len(conds))
		for i, ic := range idx.Columns[:len(conds)] {
			cd := conds[strings.ToLower(ic)]
			parts[i] = indexColumnKey(idx, columnByName(table, ic), cd.value)
		}
		prefix := strings.Join(parts, "\x00")
		if idx.Unique && len(conds) == len(idx.Columns) {
			if _, err := tree.Get([]byte(prefix)); err == nil {
				return 1, true
			}
			return 0, true
		}
		keys, complete, err := tree.KeysInRange([]byte(prefix+"\x00"), []byte(prefix+"\x00\xff"), -1)
		if err != nil || !complete {
			return 0, false
		}
		return int64(len(keys)), true
	}
	return 0, false
}

// isTemporalSQLType reports a DATE, DATETIME, TIMESTAMP, TIME or YEAR
// declared type.
func isTemporalSQLType(sqlType string) bool {
	t := strings.ToUpper(strings.TrimSpace(sqlType))
	if i := strings.IndexAny(t, "( "); i >= 0 {
		t = t[:i]
	}
	switch t {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME", "YEAR":
		return true
	}
	return false
}
