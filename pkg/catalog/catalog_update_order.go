package catalog

import (
	"sort"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// orderUpdateEntries puts a single-table UPDATE's rows in its ORDER BY
// order (of the rows' old values) before they are written, as MySQL
// updates rows in that order: `UPDATE t SET id = id + 1 ORDER BY id DESC`
// moves the largest key first, so no row lands on a key another row still
// holds. Rows used to be written in table order, which failed with a
// duplicate key. The sort is stable (ties keep table order); a sort key
// that cannot be evaluated leaves the order unchanged.
func (c *Catalog) orderUpdateEntries(table *TableDef, orderBy []*query.OrderByExpr, entries []updateEntry, args []interface{}) {
	if len(orderBy) == 0 || len(entries) < 2 {
		return
	}
	keys := make([][]interface{}, len(entries))
	for i, e := range entries {
		k := make([]interface{}, len(orderBy))
		for j, ob := range orderBy {
			v, err := evaluateExpression(c, e.oldRow, table.Columns, ob.Expr, args)
			if err != nil {
				return
			}
			k[j] = v
		}
		keys[i] = k
	}
	idx := make([]int, len(entries))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		ka, kb := keys[idx[a]], keys[idx[b]]
		for j, ob := range orderBy {
			cmp := compareOrderKey(ka[j], kb[j], ob)
			if cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	sorted := make([]updateEntry, len(entries))
	for i, k := range idx {
		sorted[i] = entries[k]
	}
	copy(entries, sorted)
}

// compareOrderKey compares two ORDER BY values: NULLs first ascending and
// last descending unless NULLS FIRST/LAST says otherwise.
func compareOrderKey(a, b interface{}, ob *query.OrderByExpr) int {
	if ob.NullsSpecified && (a == nil) != (b == nil) {
		if a == nil == ob.NullsFirst {
			return -1
		}
		return 1
	}
	cmp := compareValues(a, b)
	if ob.Desc {
		cmp = -cmp
	}
	return cmp
}
