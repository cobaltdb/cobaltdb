package catalog

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// SELECT ... FOR UPDATE with LIMIT, SKIP LOCKED or NOWAIT on one table.
//
// The single-table FOR UPDATE path (recordForUpdateReads) locked every row
// the WHERE matched, ignoring ORDER BY ... LIMIT. A job queue's
// `SELECT ... WHERE status = 'new' ORDER BY id LIMIT 1 FOR UPDATE` thus
// locked every pending job. SKIP LOCKED and NOWAIT were parsed and
// ignored, so a worker waited for the row another worker held instead of
// taking the next one, or instead of failing at once (MySQL 3572).
//
// lockForUpdateOrdered reads the matching rows' primary keys in ORDER BY
// order (a nested selectLocked) and locks them one by one:
//   - SKIP LOCKED leaves out rows another transaction holds, until
//     LIMIT + OFFSET rows are locked;
//   - NOWAIT fails with ErrLockNowait on such a row;
//   - otherwise a held row makes the statement wait, as before.
// The SELECT then reads only the rows locked here (a predicate on the row
// key added to its WHERE), so its result is exactly the claimed rows.

// ErrLockNowait is MySQL's 3572: a FOR UPDATE NOWAIT found a row locked.
var ErrLockNowait = errors.New("Statement aborted because lock(s) could not be acquired immediately and NOWAIT is set.") //nolint:staticcheck // MySQL's message

// forUpdateOrderedEligible reports whether stmt takes the ordered locking
// path: a primary key, and LIMIT, SKIP LOCKED or NOWAIT.
func forUpdateOrderedEligible(table *TableDef, stmt *query.SelectStmt) bool {
	if table == nil || len(table.PrimaryKey) == 0 || stmt.Locking == nil || stmt.Distinct {
		return false
	}
	switch strings.ToUpper(stmt.Locking.WaitPolicy) {
	case "SKIP LOCKED", "NOWAIT":
		return true
	}
	return stmt.Limit != nil
}

// lockForUpdateOrdered locks the rows of a single-table FOR UPDATE in
// ORDER BY order and returns the statement to run for its result (stmt
// restricted to the locked rows), or stmt itself when it locked nothing
// because no transaction is active.
func (c *Catalog) lockForUpdateOrdered(table *TableDef, stmt *query.SelectStmt, args []interface{}, queryTime time.Time) (*query.SelectStmt, error) {
	ts := c.getCurrentTxn()
	if ts == nil {
		return stmt, nil
	}
	tree, ok := c.tableTrees[table.Name]
	if !ok {
		return stmt, nil
	}
	policy := strings.ToUpper(stmt.Locking.WaitPolicy)
	name := table.Name
	if stmt.From != nil && stmt.From.Alias != "" {
		name = stmt.From.Alias
	}
	pkIdx := make([]int, len(table.PrimaryKey))
	cols := make([]query.Expression, len(table.PrimaryKey))
	for i, pk := range table.PrimaryKey {
		pkIdx[i] = table.GetColumnIndex(pk)
		if pkIdx[i] < 0 {
			return stmt, c.recordForUpdateReads(table, stmt, args, queryTime)
		}
		cols[i] = &query.QualifiedIdentifier{Table: name, Column: pk}
	}
	// The SELECT's own columns come first, so ORDER BY 2 and ORDER BY
	// <alias> resolve as in the statement; the key columns follow.
	keys := &query.SelectStmt{Columns: append(append([]query.Expression(nil), stmt.Columns...), cols...),
		From: stmt.From, Where: stmt.Where, OrderBy: stmt.OrderBy}
	want := -1 // rows to lock; -1: all
	if stmt.Limit != nil {
		n, err := forUpdateCount(stmt.Limit, args)
		if err != nil {
			return nil, err
		}
		want = n
		if stmt.Offset != nil {
			off, err := forUpdateCount(stmt.Offset, args)
			if err != nil {
				return nil, err
			}
			want += off
		}
	}
	if policy != "SKIP LOCKED" && want >= 0 {
		// Without skipping, the first LIMIT + OFFSET rows are the ones.
		keys.Limit = &query.NumberLiteral{Value: float64(want)}
	}
	_, rows, err := c.selectLocked(keys, args)
	if err != nil {
		return nil, err
	}
	// The key columns end each row; the SELECT's own come before them,
	// a * expanded to the table's columns.
	first := len(stmt.Columns)
	if len(rows) > 0 {
		first = len(rows[0]) - len(cols)
	}
	if first < 0 {
		return stmt, c.recordForUpdateReads(table, stmt, args, queryTime)
	}
	locked := make(map[string]bool)
	row := make([]interface{}, len(table.Columns))
	noWhere := &query.SelectStmt{}
	var last interface{} // the primary key of the last row locked
	for _, r := range rows {
		if want >= 0 && len(locked) >= want {
			break
		}
		for i, idx := range pkIdx {
			row[idx] = r[first+i]
		}
		key, ok := buildCompositePK(table, row)
		if !ok || locked[key] {
			continue
		}
		last = row[pkIdx[0]]
		valueData, gerr := tree.Get([]byte(key))
		if gerr != nil || valueData == nil {
			locked[key] = true // the transaction's own uncommitted row
			continue
		}
		if err := c.lockForUpdateRow(table, noWhere, args, queryTime, tree, []byte(key), valueData); err != nil {
			var wait *RowLockWait
			if errors.As(err, &wait) && wait.owner != 0 {
				switch policy {
				case "SKIP LOCKED":
					continue
				case "NOWAIT":
					return nil, ErrLockNowait
				}
			}
			return nil, err
		}
		locked[key] = true
	}
	// REPEATABLE READ and SERIALIZABLE (catalog_gap_locks.go): the rows
	// and gaps the ordered read covers. SKIP LOCKED takes none, as it
	// would hold back the inserts it is used to leave alone.
	if gapLocking(ts) && policy != "SKIP LOCKED" {
		truncated := want >= 0 && len(locked) >= want
		if err := c.lockOrderedGaps(ts, table, stmt, args, name, last, truncated); err != nil {
			var wait *RowLockWait
			if policy == "NOWAIT" && errors.As(err, &wait) && wait.owner != 0 {
				return nil, ErrLockNowait
			}
			return nil, err
		}
	}
	restricted := *stmt
	restricted.Where = forUpdateKeyFilter(table, stmt.Where, locked)
	return &restricted, nil
}

// forUpdateKeyFilter is where AND "the row's key is one of keys".
func forUpdateKeyFilter(table *TableDef, where query.Expression, keys map[string]bool) query.Expression {
	filter := &query.PredicateFunc{Fn: func(ev query.Evaluator) (interface{}, error) {
		ctx, ok := ev.(*EvalContext)
		if !ok || len(ctx.Row) < len(table.Columns) {
			return nil, fmt.Errorf("FOR UPDATE: unexpected evaluator %T", ev)
		}
		key, ok := buildCompositePK(table, ctx.Row[:len(table.Columns)])
		return ok && keys[key], nil
	}}
	if where == nil {
		return filter
	}
	return &query.BinaryExpr{Left: where, Operator: query.TokenAnd, Right: filter}
}

// forUpdateCount evaluates a LIMIT or OFFSET.
func forUpdateCount(e query.Expression, args []interface{}) (int, error) {
	v, err := EvalExpression(e, args)
	if err != nil {
		return 0, err
	}
	n, ok := toInt(v)
	if !ok || n < 0 {
		return 0, fmt.Errorf("LIMIT and OFFSET must be non-negative integers")
	}
	return n, nil
}
