package catalog

import (
	"fmt"
	"sort"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// orderUpdateEntries puts a single-table UPDATE's rows in its ORDER BY
// order (of the rows' old values) before they are written, as MySQL
// updates rows in that order: `UPDATE t SET id = id + 1 ORDER BY id DESC`
// moves the largest key first, so no row lands on a key another row still
// holds. Rows used to be written in table order, which failed with a
// duplicate key.
func (c *Catalog) orderUpdateEntries(table *TableDef, orderBy []*query.OrderByExpr, entries []updateEntry, args []interface{}) {
	rows := make([][]interface{}, len(entries))
	for i := range entries {
		rows[i] = entries[i].oldRow
	}
	if perm := c.rowOrder(table, orderBy, rows, args); perm != nil {
		sorted := make([]updateEntry, len(entries))
		for i, k := range perm {
			sorted[i] = entries[k]
		}
		copy(entries, sorted)
	}
}

// orderDeleteEntries puts a single-table DELETE's rows in its ORDER BY
// order before they are deleted, as MySQL deletes them in that order:
// `DELETE FROM tree ORDER BY depth DESC` removes children before the
// parents their foreign key references.
func (c *Catalog) orderDeleteEntries(table *TableDef, orderBy []*query.OrderByExpr, entries []deleteEntry, args []interface{}) {
	rows := make([][]interface{}, len(entries))
	for i := range entries {
		rows[i] = entries[i].row
		if rows[i] == nil {
			return
		}
	}
	if perm := c.rowOrder(table, orderBy, rows, args); perm != nil {
		sorted := make([]deleteEntry, len(entries))
		for i, k := range perm {
			sorted[i] = entries[k]
		}
		copy(entries, sorted)
	}
}

// rowOrder returns the stable ORDER BY permutation of a table's rows (ties
// keep table order), or nil when there is nothing to order or a sort key
// cannot be evaluated (the order is then left unchanged).
func (c *Catalog) rowOrder(table *TableDef, orderBy []*query.OrderByExpr, rows [][]interface{}, args []interface{}) []int {
	if len(orderBy) == 0 || len(rows) < 2 {
		return nil
	}
	keys := make([][]interface{}, len(rows))
	for i, row := range rows {
		k := make([]interface{}, len(orderBy))
		for j, ob := range orderBy {
			v, err := evaluateExpression(c, row, table.Columns, ob.Expr, args)
			if err != nil {
				return nil
			}
			k[j] = v
		}
		keys[i] = k
	}
	idx := make([]int, len(rows))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		ka, kb := keys[idx[a]], keys[idx[b]]
		for j, ob := range orderBy {
			if cmp := compareOrderKey(ka[j], kb[j], ob); cmp != 0 {
				return cmp < 0
			}
		}
		return false
	})
	return idx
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

// orderedSetEvaluation reports whether an UPDATE must evaluate its SET
// values in ORDER BY order: a value assigning a user variable
// (`SET pos = (@n := @n + 1) ORDER BY pos`, MySQL's renumbering idiom)
// sees the rows in that order. Such statements scan with no SET values
// first (setlessUpdate), order the matched rows, and then evaluate SET
// row by row (evaluateOrderedSet).
func orderedSetEvaluation(stmt *query.UpdateStmt) bool {
	if len(stmt.OrderBy) == 0 {
		return false
	}
	if stmt.ReadOrder {
		return true // updateInReadOrder: unique keys checked in write order
	}
	for _, s := range stmt.Set {
		if query.ExprAssignsUserVariables(s.Value) {
			return true
		}
	}
	return false
}

// setlessUpdate is stmt without SET values: scanning with it finds the
// matched rows (with their read tracking and RLS checks) without
// evaluating anything per row.
func setlessUpdate(stmt *query.UpdateStmt) *query.UpdateStmt {
	cp := *stmt
	cp.Set = nil
	return &cp
}

// evaluateOrderedSet runs process (the per-row SET evaluation and checks)
// over matched rows in ORDER BY order and returns the entries it builds.
func (c *Catalog) evaluateOrderedSet(table *TableDef, stmt *query.UpdateStmt, matched []updateEntry, args []interface{},
	process func(e updateEntry, entries *[]updateEntry, rowsAffected *int64) error) ([]updateEntry, int64, error) {
	c.orderUpdateEntries(table, stmt.OrderBy, matched, args)
	var entries []updateEntry
	var rowsAffected int64
	for _, e := range matched {
		if err := process(e, &entries, &rowsAffected); err != nil {
			return entries, rowsAffected, err
		}
	}
	return entries, rowsAffected, nil
}

// updateSetColumnIndices resolves an UPDATE's SET columns (1054 for an
// unknown one) and refuses writes to generated columns.
func updateSetColumnIndices(table *TableDef, stmt *query.UpdateStmt) ([]int, error) {
	idx := make([]int, len(stmt.Set))
	for i, s := range stmt.Set {
		idx[i] = table.GetColumnIndex(s.Column)
		if idx[i] < 0 {
			return nil, fmt.Errorf("Unknown column '%s' in 'field list'", s.Column) //nolint:staticcheck // MySQL's message (1054)
		}
	}
	if err := checkSetGeneratedColumns(table, idx); err != nil {
		return nil, err
	}
	return idx, nil
}

// treeNamed returns the scanned tree called name (a partition's), or the
// first one.
func (s *updateSnapshot) treeNamed(name string) btree.TreeStore {
	for i, n := range s.treeNames {
		if n == name {
			return s.trees[i]
		}
	}
	return s.trees[0]
}
