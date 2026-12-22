package catalog

import (
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// recordForUpdateJoinReads implements SELECT ... FOR UPDATE for the
// statements recordForUpdateReads does not handle: joins, aggregates and
// GROUP BY, and WHERE clauses with subqueries. As InnoDB does, it locks
// the rows of every base table the result is built from (only the tables
// FOR UPDATE OF names, when it names some): for each table it runs the
// statement's FROM, JOINs and WHERE once more, selecting that table's
// primary key, and locks and records each row found
// (lockForUpdateRow): a superset of the rows behind the result (HAVING is
// not applied), which is safe; ORDER BY ... LIMIT is kept when no
// grouping can merge rows. These statements used to lock
// nothing, so a read-modify-write through a join could lose updates.
//
// Tables without a primary key (rows keyed by a hidden row id), derived
// tables, views and partitioned tables are not locked. Must be called with
// c.mu held, from the select path (it runs a nested selectLocked).
func (c *Catalog) recordForUpdateJoinReads(stmt *query.SelectStmt, args []interface{}, queryTime time.Time, hasAggregates bool) error {
	if c.getCurrentTxn() == nil || stmt.From == nil || stmt.AsOf != nil {
		return nil
	}
	refs := []*query.TableRef{stmt.From}
	for _, j := range stmt.Joins {
		refs = append(refs, j.Table)
	}
	noWhere := &query.SelectStmt{}
	// Without grouping or DISTINCT, each result row comes from one row of
	// each table, so ORDER BY/LIMIT select the same rows here.
	limited := stmt.Limit != nil && len(stmt.GroupBy) == 0 && stmt.Having == nil &&
		!stmt.Distinct && !hasAggregates
	ts := c.getCurrentTxn()
	for _, ref := range refs {
		name := ref.Alias
		if name == "" {
			name = ref.Name
		}
		if gapLocking(ts) && forUpdateTargets(stmt.Locking, name, ref.Name) {
			// REPEATABLE READ and SERIALIZABLE (catalog_gap_locks.go): a
			// table's own key conditions bound what is locked of it;
			// without them it is locked whole.
			if gt := c.gapLockTable(ref); gt != nil {
				if err := c.lockReadGaps(ts, gt, stmt.Where, args, []string{name}, len(refs) == 1, ts.shareLocking); err != nil {
					return err
				}
			}
		}
		table := c.joinBaseTable(ref)
		if table == nil || len(table.PrimaryKey) == 0 {
			continue
		}
		if !forUpdateTargets(stmt.Locking, name, ref.Name) {
			continue
		}
		tree, ok := c.tableTrees[table.Name]
		if !ok {
			continue
		}
		pkIdx := make([]int, len(table.PrimaryKey))
		cols := make([]query.Expression, len(table.PrimaryKey))
		for i, pk := range table.PrimaryKey {
			pkIdx[i] = table.GetColumnIndex(pk)
			if pkIdx[i] < 0 {
				return nil
			}
			cols[i] = &query.QualifiedIdentifier{Table: name, Column: pk}
		}
		keys := &query.SelectStmt{Columns: cols, From: stmt.From, Joins: stmt.Joins, Where: stmt.Where}
		var rows [][]interface{}
		var err error
		if limited {
			// ORDER BY ... LIMIT n locks the rows of the first n results
			// only (a job queue claiming one row must not lock them all).
			// An ORDER BY naming a SELECT alias does not resolve here:
			// lock without the limit then.
			ordered := *keys
			ordered.OrderBy, ordered.Limit, ordered.Offset = stmt.OrderBy, stmt.Limit, stmt.Offset
			_, rows, err = c.selectLocked(&ordered, args)
		}
		if !limited || err != nil {
			if _, rows, err = c.selectLocked(keys, args); err != nil {
				return err
			}
		}
		row := make([]interface{}, len(table.Columns))
		seen := make(map[string]bool, len(rows))
	rowLoop:
		for _, r := range rows {
			for i, idx := range pkIdx {
				if i >= len(r) || r[i] == nil {
					continue rowLoop // the outer side of a LEFT JOIN found no row
				}
				row[idx] = r[i]
			}
			key, ok := buildCompositePK(table, row)
			if !ok || seen[key] {
				continue
			}
			seen[key] = true
			valueData, gerr := tree.Get([]byte(key))
			if gerr != nil || valueData == nil {
				continue // the transaction's own uncommitted row
			}
			if err := c.lockForUpdateRow(table, noWhere, args, queryTime, tree, []byte(key), valueData); err != nil {
				return err
			}
		}
	}
	return nil
}

// gapLockTable is the base table ref reads, partitioned ones included,
// or nil for views, derived tables and CTEs.
func (c *Catalog) gapLockTable(ref *query.TableRef) *TableDef {
	if t := c.joinBaseTable(ref); t != nil {
		return t
	}
	if ref == nil || ref.Subquery != nil || ref.SubqueryStmt != nil || ref.JoinGroup != nil {
		return nil
	}
	if _, ok := c.lookupCTEResult(ref.Name); ok {
		return nil
	}
	if t, err := c.getTableLocked(ref.Name); err == nil && t.Partition != nil {
		return t
	}
	return nil
}

// forUpdateTargets reports whether FOR UPDATE [OF t, ...] covers the table
// referenced as alias (its alias, or its name without one) or name.
func forUpdateTargets(l *query.SelectLockingClause, alias, name string) bool {
	if l == nil || len(l.Targets) == 0 {
		return true
	}
	for _, t := range l.Targets {
		if strings.EqualFold(t, alias) || strings.EqualFold(t, name) {
			return true
		}
	}
	return false
}
