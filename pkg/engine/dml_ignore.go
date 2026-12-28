package engine

import (
	"context"
	"errors"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// UPDATE IGNORE and DELETE IGNORE (MySQL): a row whose change fails a
// duplicate key, a foreign key, a CHECK constraint or the table's
// partitions (1526/1748) is left as it is and the statement goes
// on with the other rows, instead of failing as a whole; the error becomes
// a warning. A single-table
// statement of a table with a primary key runs row by row: the keys of
// the rows it matches are read first (in its ORDER BY / LIMIT), then each
// row is changed by its own statement, and a row that fails one of those
// checks is skipped. Other shapes run as a plain UPDATE/DELETE.

// ignorableRowError reports whether err is a per-row failure IGNORE skips.
func ignorableRowError(err error) bool {
	var dup *catalog.DuplicateKeyError
	var fk *catalog.ForeignKeyError
	var check *catalog.CheckError
	return errors.As(err, &dup) || errors.As(err, &fk) || errors.As(err, &check) ||
		errors.Is(err, catalog.ErrForeignKeyViolation) || errors.Is(err, catalog.ErrReferencedRowExists) ||
		catalog.IsPartitionMiss(err)
}

// ignoreRowKeys returns the primary key columns of table and the key
// values of the rows `where` (with order and limit) matches, or ok false
// when the statement is not run row by row.
func (db *DB) ignoreRowKeys(ctx context.Context, table, alias string, where query.Expression, orderBy []*query.OrderByExpr, limit query.Expression, args []interface{}) ([]string, [][]interface{}, bool, error) {
	def, err := db.catalog.GetTable(table)
	if err != nil || len(def.PrimaryKey) == 0 {
		return nil, nil, false, nil //nolint:nilerr // the plain statement reports a missing table
	}
	cols := make([]query.Expression, len(def.PrimaryKey))
	for i, c := range def.PrimaryKey {
		cols[i] = &query.Identifier{Name: c}
	}
	sel := &query.SelectStmt{
		Columns: cols,
		From:    &query.TableRef{Name: table, Alias: alias},
		Where:   where,
		OrderBy: orderBy,
		Limit:   limit,
	}
	unbind := catalog.BindRowPick() // the rows in the order the change reads them
	rows, err := db.query(ctx, "", sel, args)
	unbind()
	if err != nil {
		return nil, nil, false, err
	}
	defer rows.Close()
	return def.PrimaryKey, rows.rows, true, nil
}

// rowKeyCondition is where AND pk1 = v1 AND ... for one row.
func rowKeyCondition(where query.Expression, pk []string, key []interface{}) query.Expression {
	cond := where
	for i, c := range pk {
		eq := query.Expression(&query.BinaryExpr{Left: &query.Identifier{Name: c}, Operator: query.TokenEq, Right: paramLiteral(key[i])})
		if key[i] == nil {
			eq = &query.IsNullExpr{Expr: &query.Identifier{Name: c}}
		}
		if cond == nil {
			cond = eq
		} else {
			cond = &query.BinaryExpr{Left: cond, Operator: query.TokenAnd, Right: eq}
		}
	}
	return cond
}

// executeUpdateIgnore runs UPDATE IGNORE row by row (see above).
func (db *DB) executeUpdateIgnore(ctx context.Context, stmt *query.UpdateStmt, args []interface{}) (Result, bool, error) {
	if stmt.From != nil || len(stmt.Joins) > 0 || len(stmt.Returning) > 0 {
		return Result{}, false, nil
	}
	pk, keys, ok, err := db.ignoreRowKeys(ctx, stmt.Table, stmt.Alias, stmt.Where, stmt.OrderBy, stmt.Limit, args)
	if err != nil || !ok {
		return Result{}, false, err
	}
	total := Result{changedKnown: true}
	defer catalog.SetWarningRowOffset(0)
	for i, key := range keys {
		cp := *stmt
		cp.Ignore = false
		cp.OrderBy, cp.Limit = nil, nil
		cp.Where = rowKeyCondition(stmt.Where, pk, key)
		catalog.SetWarningRowOffset(i) // the row's warnings name it ("at row 3"), as one statement's do
		res, err := db.executeUpdate(ctx, &cp, args)
		if err != nil {
			if ignorableRowError(err) {
				// MySQL turns the error into a warning; the row still
				// counts as matched ("Rows matched: 1  Changed: 0").
				catalog.NoteWarning(err)
				total.RowsAffected++
				continue
			}
			return Result{}, true, err
		}
		total.RowsAffected += res.RowsAffected
		total.rowsChanged += res.rowsChanged
	}
	return total, true, nil
}

// executeDeleteIgnore runs DELETE IGNORE row by row (see above).
func (db *DB) executeDeleteIgnore(ctx context.Context, stmt *query.DeleteStmt, args []interface{}) (Result, bool, error) {
	if len(stmt.Using) > 0 || len(stmt.Joins) > 0 || len(stmt.ExtraTargets) > 0 || len(stmt.Returning) > 0 || stmt.Truncate {
		return Result{}, false, nil
	}
	pk, keys, ok, err := db.ignoreRowKeys(ctx, stmt.Table, stmt.Alias, stmt.Where, stmt.OrderBy, stmt.Limit, args)
	if err != nil || !ok {
		return Result{}, false, err
	}
	var total Result
	for _, key := range keys {
		cp := *stmt
		cp.Ignore = false
		cp.OrderBy, cp.Limit = nil, nil
		cp.Where = rowKeyCondition(stmt.Where, pk, key)
		res, err := db.executeDelete(ctx, &cp, args)
		if err != nil {
			if ignorableRowError(err) {
				catalog.NoteWarning(err) // MySQL turns the error into a warning
				continue
			}
			return Result{}, true, err
		}
		total.RowsAffected += res.RowsAffected
	}
	return total, true, nil
}
