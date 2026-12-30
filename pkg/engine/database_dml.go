package engine

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// executeInsert executes INSERT
func (db *DB) executeInsert(ctx context.Context, stmt *query.InsertStmt, args []interface{}) (Result, error) {
	if stmt.OnConflict != nil && stmt.OnConflict.DoUpdate != nil {
		var returning *Rows
		if len(stmt.Returning) > 0 {
			returning = &Rows{}
		}
		result, err := db.executeUpsert(ctx, stmt, args, returning)
		if err == nil {
			result.returning = returning
		}
		if err == nil && result.records > 0 && (stmt.Select != nil || result.records > 1) {
			// MySQL's duplicates of ON DUPLICATE KEY UPDATE: the updated
			// rows, counted 2 each in the affected rows.
			result.hasInfo = true
			if d := result.RowsAffected - result.records + 2*result.ignoredUpdates; d > 0 {
				result.duplicates = d
			}
		}
		return result, err
	}
	var explicit int64
	var records catalog.InsertRecords
	ctx = catalog.WithInsertRecords(catalog.WithExplicitInsertID(ctx, &explicit), &records)
	lastInsertID, rowsAffected, err := db.catalog.Insert(ctx, stmt, args)
	if err != nil {
		return Result{}, err
	}
	result := Result{LastInsertID: lastInsertID, RowsAffected: rowsAffected, explicitInsertID: explicit}
	result.setInsertInfo(stmt, records.N)
	return result, nil
}

// setInsertInfo sets MySQL's info of a multi-row INSERT/REPLACE or an
// INSERT ... SELECT from the rows it read (counted is the catalog's count,
// 0 when it counted none): duplicates are the rows an IGNORE skipped, or
// the rows a REPLACE deleted.
func (r *Result) setInsertInfo(stmt *query.InsertStmt, counted int64) {
	if stmt.Select == nil && len(stmt.Values) < 2 {
		return
	}
	records := int64(len(stmt.Values))
	if stmt.Select != nil || counted > records {
		records = counted
	}
	if stmt.Select != nil && counted == 0 && r.RowsAffected > 0 {
		records = r.RowsAffected // not counted (a path without the counter)
	}
	r.records, r.hasInfo = records, true
	switch stmt.ConflictAction {
	case query.ConflictIgnore:
		if d := records - r.RowsAffected; d > 0 {
			r.duplicates = d
		}
	case query.ConflictReplace:
		if d := r.RowsAffected - records; d > 0 {
			r.duplicates = d
		}
	}
}

// executeUpsert implements INSERT ... ON CONFLICT (...) DO UPDATE SET ... by
// attempting a per-row insert and, on a unique/primary-key conflict, applying
// the UPDATE assignments to the conflicting row. Safe under the catalog's
// single-writer model (the conflict check-then-act holds while we run).
func (db *DB) executeUpsert(ctx context.Context, stmt *query.InsertStmt, args []interface{}, returning *Rows) (Result, error) {
	// Each successful INSERT or UPDATE replaces the statement capture.
	// Collect it immediately, including the column names of an empty result.
	var capture *catalog.ReturningCapture
	if returning != nil {
		capture = &catalog.ReturningCapture{}
		ctx = catalog.WithReturningCapture(ctx, capture)
	}
	collect := func() {
		if capture == nil {
			return
		}
		rows, cols := capture.Results()
		if returning.columns == nil {
			returning.columns = cols
		}
		returning.rows = append(returning.rows, rows...)
	}

	table, err := db.catalog.GetTable(stmt.Table)
	if err != nil {
		return Result{}, err
	}
	if err := upsertUnknownTarget(stmt, table); err != nil {
		return Result{}, err
	}

	// An explicit target must identify a unique row. Otherwise a duplicate
	// on another key could turn the update into a multi-row write.
	conflictTargets, targetIndexes := db.upsertConflictTargets(stmt.Table, table)
	if cols := stmt.OnConflict.Columns; len(cols) > 0 {
		i := conflictKeyIndex(cols, conflictTargets)
		if i < 0 {
			return Result{}, fmt.Errorf("ON CONFLICT target (%s) does not match a primary or unique key", strings.Join(cols, ", "))
		}
		conflictTargets = conflictTargets[i : i+1]
		targetIndexes = targetIndexes[i : i+1]
	}
	if len(conflictTargets) == 0 && !stmt.OnConflict.DuplicateKey {
		return Result{}, fmt.Errorf("ON CONFLICT DO UPDATE requires a conflict target, primary key, or unique key")
	}

	// Source rows come from VALUES, or from a materialized INSERT ... SELECT
	// (with the SELECT's columns the assignments read, upsert_select_source.go).
	valueRows := stmt.Values
	var sourceValues []map[string]query.Expression // per row, for sourceRefs
	sourceSel, sourceRefs, planErr := db.upsertSourcePlan(stmt, table)
	if planErr != nil {
		return Result{}, planErr
	}
	if stmt.Select != nil {
		// Partitioned tables come in index order, as the INSERT's own
		// SELECT reads them (catalog.BindOrderedPartitionReads).
		unbind := catalog.BindOrderedPartitionReads()
		rows, qerr := db.query(ctx, "", sourceSel, args)
		unbind()
		if qerr != nil {
			return Result{}, qerr
		}
		cols := rows.Columns()
		hidden := len(sourceSel.Columns) - len(stmt.Select.Columns)
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if scanErr := rows.Scan(ptrs...); scanErr != nil {
				_ = rows.Close()
				return Result{}, scanErr
			}
			if len(sourceRefs) > 0 {
				refValues := make(map[string]query.Expression, len(sourceRefs))
				for _, r := range sourceRefs {
					refValues[r.key] = valueToLiteralExpr(vals[r.position(len(vals), hidden)])
				}
				sourceValues = append(sourceValues, refValues)
				vals = vals[:len(vals)-hidden]
			}
			exprs := make([]query.Expression, len(vals))
			for j, v := range vals {
				exprs[j] = valueToLiteralExpr(v)
			}
			valueRows = append(valueRows, exprs)
		}
		if cerr := rows.Close(); cerr != nil {
			return Result{}, cerr
		}
		if len(valueRows) == 0 {
			// No per-row Insert will validate the target. Preserve the source
			// width without rerunning the SELECT or counting assignment-only
			// columns appended by upsertSourcePlan.
			plain := &query.InsertStmt{
				Table:     stmt.Table,
				Columns:   stmt.Columns,
				Select:    emptyLiteralSelect(cols[:len(cols)-hidden]),
				Returning: stmt.Returning,
			}
			if _, _, err := db.catalog.Insert(ctx, plain, args); err != nil {
				return Result{}, err
			}
			collect()
			return Result{upsert: true}, nil
		}
	}

	if len(conflictTargets) == 0 {
		// A table without a PRIMARY KEY or UNIQUE key has no duplicate
		// to update: MySQL inserts the rows.
		plain := &query.InsertStmt{Table: stmt.Table, Columns: stmt.Columns, Values: valueRows, Returning: stmt.Returning}
		lastID, n, err := db.catalog.Insert(ctx, plain, args)
		if err != nil {
			return Result{}, err
		}
		collect()
		return Result{RowsAffected: n, LastInsertID: lastID, upsert: true, rowsChanged: n, records: int64(len(valueRows))}, nil
	}

	// Map column name -> position within each inserted value row.
	colPos := make(map[string]int)
	if len(stmt.Columns) > 0 {
		for i, c := range stmt.Columns {
			colPos[strings.ToLower(c)] = i
		}
	} else {
		for i, c := range table.Columns {
			colPos[strings.ToLower(c.Name)] = i
		}
	}

	result := Result{upsert: true}
	upsertRowAlias := newUpsertAlias(stmt.OnConflict).withJSONColumns(table, colPos).withDefaults(db, table, stmt.Table, colPos)
	if len(valueRows) > 0 {
		// A reference the clause cannot resolve (new.c of a column the
		// INSERT leaves out) fails the statement before any row is written,
		// as in MySQL.
		probe := valueRows[0]
		probePos, probeAlias := colPos, upsertRowAlias
		if !stmt.OnConflict.DuplicateKey {
			// EXCLUDED names the complete proposed row, even when the
			// INSERT column list omits a generated column.
			probePos, probe, probeAlias = db.upsertProposedRow(stmt, table, nil)
		}
		if _, err := substituteUpsertValuesInSetClauses(stmt.OnConflict.DoUpdate, probePos, probe, probeAlias); err != nil {
			return Result{}, err
		}
	}
	reserve := newUpsertAutoIncReservation(db, stmt, table, len(valueRows))
	defer reserve.finish()
	// With BEFORE INSERT triggers, the conflicting row is the one the row
	// the triggers leave conflicts with, and VALUES(c) / new.c read that
	// row, as in MySQL (upsertProposedRow).
	triggered := stmt.OnConflict.DuplicateKey && len(stmt.OnConflict.RowColumns) == 0 && db.hasBeforeInsertTrigger(stmt.Table)
	for rowIdx, row := range valueRows {
		doUpdate, onWhere := stmt.OnConflict.DoUpdate, stmt.OnConflict.Where
		if sourceValues != nil {
			doUpdate = make([]*query.SetClause, len(stmt.OnConflict.DoUpdate))
			for i, set := range stmt.OnConflict.DoUpdate {
				c := *set
				c.Value = substituteUpsertSource(set.Value, sourceValues[rowIdx])
				doUpdate[i] = &c
			}
			onWhere = substituteUpsertSource(onWhere, sourceValues[rowIdx])
		}
		row = db.upsertRowValues(ctx, table, colPos, row, args)
		single := &query.InsertStmt{Table: stmt.Table, Columns: stmt.Columns, Values: [][]query.Expression{row}, Returning: stmt.Returning}
		var explicit int64
		reserve.before()
		insCtx := catalog.WithExplicitInsertID(ctx, &explicit)
		var proposedValues []interface{}
		if !stmt.OnConflict.DuplicateKey {
			insCtx = catalog.WithProposedRow(insCtx, stmt.Table, &proposedValues)
		} else if triggered {
			insCtx = catalog.WithTriggeredRow(insCtx, stmt.Table, func(_ context.Context, values []interface{}) error {
				proposedValues = append([]interface{}(nil), values...)
				return nil
			})
		}
		lastID, n, insErr := db.catalog.Insert(insCtx, single, args)
		reserve.after(insErr == nil, explicit)
		if insErr == nil {
			collect()
			result.RowsAffected += n
			result.rowsChanged += n
			if explicit > 0 {
				result.explicitInsertID = explicit
			}
			if result.LastInsertID == 0 { // the first generated id, as in MySQL
				result.LastInsertID = lastID
			}
			continue
		}
		ignore := stmt.ConflictAction == query.ConflictIgnore
		if !isUniqueConflictError(insErr) {
			if ignore && ignorableRowError(insErr) {
				continue // INSERT IGNORE: the row is skipped
			}
			return Result{}, insErr
		}

		colPos, row, upsertRowAlias := colPos, row, upsertRowAlias
		if proposedValues != nil {
			colPos, row, upsertRowAlias = db.upsertProposedRow(stmt, table, proposedValues)
		}
		updated := false
		for ti, conflictCols := range conflictTargets {
			// Build WHERE matching the conflict target to this row's values,
			// reusing the row's own value expressions directly.
			var where query.Expression
			missingTarget := ""
			plainCols := conflictCols
			if ti < len(targetIndexes) && targetIndexes[ti] != "" {
				// A unique index keyed by column prefixes: the row holding
				// the new row's key, not its values.
				if where = db.upsertPrefixConflict(ctx, table, targetIndexes[ti], conflictCols, colPos, row, args); where == nil {
					continue
				}
				plainCols = nil
			}
			for _, cc := range plainCols {
				var value query.Expression
				if pos, ok := colPos[strings.ToLower(cc)]; ok && pos < len(row) {
					value = row[pos]
				} else if v, ok := upsertFunctionalKeyValue(table, cc, colPos, row); ok {
					// A functional unique key part: its expression over the
					// row's values (functional_index.go).
					value = v
				} else {
					missingTarget = cc
					break
				}
				eq := &query.BinaryExpr{Left: &query.Identifier{Name: cc}, Operator: query.TokenEq, Right: value}
				if where == nil {
					where = eq
				} else {
					where = &query.BinaryExpr{Left: where, Operator: query.TokenAnd, Right: eq}
				}
			}
			if missingTarget != "" {
				if len(stmt.OnConflict.Columns) > 0 {
					return Result{}, fmt.Errorf("ON CONFLICT target column %q not present in inserted values", missingTarget)
				}
				continue
			}

			updateSet, substErr := substituteUpsertValuesInSetClauses(doUpdate, colPos, row, upsertRowAlias)
			if substErr != nil {
				return Result{}, substErr
			}
			updWhere := where
			if onWhere != nil {
				cond, condErr := substituteUpsertValuesExpr(onWhere, colPos, row, upsertRowAlias)
				if condErr != nil {
					return Result{}, condErr
				}
				updWhere = &query.BinaryExpr{Left: where, Operator: query.TokenAnd, Right: cond}
			}
			upd := &query.UpdateStmt{Table: stmt.Table, Set: updateSet, Where: updWhere, Returning: stmt.Returning}
			var changed int64
			_, n, updErr := db.catalog.Update(catalog.WithChangedRowsCounter(ctx, &changed), upd, args)
			if updErr != nil {
				if ignore && ignorableRowError(updErr) {
					// INSERT IGNORE: the row's update is skipped, warned
					// and counted as a duplicate, as in MySQL.
					catalog.NoteWarning(updErr)
					result.ignoredUpdates++
					updated = true
					break
				}
				return Result{}, updErr
			}
			collect()
			if n > 0 {
				if stmt.OnConflict.DuplicateKey {
					// MySQL reports an updated row as 2 affected rows, so
					// clients tell an update from an insert, and a row the
					// update left as it was as 0 (1 with CLIENT_FOUND_ROWS).
					result.rowsChanged += 2 * changed
					if changed == 0 {
						n = 1
					} else {
						n *= 2
					}
				} else {
					result.rowsChanged += n
				}
				result.RowsAffected += n
				if id, ok := db.autoIncrementValueOf(table, where, args); ok {
					// MySQL's OK packet carries the updated row's id.
					result.explicitInsertID = id
				}
				updated = true
				break
			}
			if stmt.OnConflict.Where != nil {
				// The DO UPDATE ... WHERE condition is false for the
				// conflicting row: the row is skipped, not an error.
				exists, existsErr := db.rowExists(ctx, stmt.Table, where, args)
				if existsErr != nil {
					return Result{}, existsErr
				}
				if exists {
					updated = true
					break
				}
			}
		}
		if !updated {
			return Result{}, insErr
		}
	}
	result.records = int64(len(valueRows))
	return result, nil
}

// autoIncrementValueOf reads the AUTO_INCREMENT column of the row of
// table matching where.
func (db *DB) autoIncrementValueOf(table *catalog.TableDef, where query.Expression, args []interface{}) (int64, bool) {
	col := ""
	for _, c := range table.Columns {
		if c.AutoIncrement {
			col = c.Name
			break
		}
	}
	if col == "" {
		return 0, false
	}
	sel := &query.SelectStmt{
		Columns: []query.Expression{&query.Identifier{Name: col}},
		From:    &query.TableRef{Name: table.Name},
		Where:   where,
		Limit:   &query.NumberLiteral{Value: 1, Raw: "1"},
	}
	_, rows, err := db.catalog.Select(sel, args)
	if err != nil || len(rows) == 0 || len(rows[0]) == 0 {
		return 0, false
	}
	switch v := rows[0][0].(type) {
	case int64:
		return v, v > 0
	case float64:
		return int64(v), v > 0
	}
	return 0, false
}

// upsertRowValues gives an upsert row the values its INSERT stores, so
// the conflict lookup and VALUES()/row-alias references see the same
// values: an expression with a non-deterministic function (Shlink's
// `VALUES (0, RAND() * 100, 1) ON DUPLICATE KEY UPDATE count = count + 1`)
// was evaluated again for the lookup and found no row, and a fraction for
// an integer column was compared unrounded, so the INSERT failed with a
// duplicate key instead of updating. Such values (and every expression for
// an integer column) are evaluated once and converted like the write; a
// value that cannot be evaluated alone (it names a column) or converted is
// left as written.
func (db *DB) upsertRowValues(ctx context.Context, table *catalog.TableDef, colPos map[string]int, row []query.Expression, args []interface{}) []query.Expression {
	var out []query.Expression
	for i := range table.Columns {
		col := &table.Columns[i]
		pos, ok := colPos[strings.ToLower(col.Name)]
		if !ok || pos >= len(row) {
			continue
		}
		integer := col.Type == "INTEGER" || col.Type == "BOOLEAN"
		var v interface{}
		switch e := row[pos].(type) {
		case *query.DefaultExpr, *query.StringLiteral, *query.NullLiteral, *query.BooleanLiteral:
			continue
		case *query.NumberLiteral, *query.PlaceholderExpr:
			if !integer {
				continue
			}
			if n, isNum := e.(*query.NumberLiteral); isNum {
				v = n.Value
				if n.Raw != "" && !strings.ContainsAny(n.Raw, ".eE") {
					continue // an integer already
				}
			} else {
				idx := e.(*query.PlaceholderExpr).Index
				if idx >= len(args) {
					continue
				}
				f, isFloat := args[idx].(float64)
				if !isFloat || f == float64(int64(f)) {
					continue
				}
				v = f
			}
		default:
			if !integer && !query.HasNonDeterministicFunction(e) {
				continue
			}
			value, err := db.evaluateStandalone(ctx, e, args)
			if err != nil {
				continue
			}
			v = value
		}
		stored, err := catalog.ColumnStoredValue(col, v)
		if err != nil {
			continue
		}
		if out == nil {
			out = append([]query.Expression(nil), row...)
		}
		out[pos] = valueToLiteralExpr(stored)
	}
	if out == nil {
		return row
	}
	return out
}

// evaluateStandalone evaluates expr as a SELECT without FROM.
func (db *DB) evaluateStandalone(ctx context.Context, expr query.Expression, args []interface{}) (interface{}, error) {
	rows, err := db.query(ctx, "", &query.SelectStmt{Columns: []query.Expression{expr}}, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var v interface{}
	if rows.Next() {
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
	}
	return v, nil
}

// rowExists reports whether table has a row matching where.
func (db *DB) rowExists(ctx context.Context, table string, where query.Expression, args []interface{}) (bool, error) {
	rows, err := db.query(ctx, "", &query.SelectStmt{
		Columns: []query.Expression{&query.NumberLiteral{Value: 1, Raw: "1"}},
		From:    &query.TableRef{Name: table},
		Where:   where,
		Limit:   &query.NumberLiteral{Value: 1, Raw: "1"},
	}, args)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	return rows.Next(), nil
}

// conflictKeyIndex matches a complete key regardless of column order.
func conflictKeyIndex(cols []string, keys [][]string) int {
	wanted := make(map[string]bool, len(cols))
	for _, col := range cols {
		wanted[strings.ToLower(col)] = true
	}
	if len(wanted) != len(cols) {
		return -1
	}
nextKey:
	for i, key := range keys {
		if len(key) != len(cols) {
			continue
		}
		for _, col := range key {
			if !wanted[strings.ToLower(col)] {
				continue nextKey
			}
		}
		return i
	}
	return -1
}

// upsertConflictTargets lists the keys an ON DUPLICATE KEY UPDATE row can
// conflict on, with, per key, the name of a unique index whose keys hold
// column prefixes ("" for keys compared by whole values), whose holder is
// found by key (upsertPrefixConflict).
func (db *DB) upsertConflictTargets(tableName string, table *catalog.TableDef) ([][]string, []string) {
	var targets [][]string
	var indexes []string
	seen := make(map[string]bool)
	add := func(cols []string, index string) {
		if len(cols) == 0 {
			return
		}
		keyParts := make([]string, len(cols))
		for i, col := range cols {
			keyParts[i] = strings.ToLower(col)
		}
		key := strings.Join(keyParts, "\x00") + "\x00" + index
		if seen[key] {
			return
		}
		seen[key] = true
		targets = append(targets, append([]string(nil), cols...))
		indexes = append(indexes, index)
	}

	add(table.PrimaryKey, "")
	for _, col := range table.Columns {
		if col.Unique {
			add([]string{col.Name}, "")
		}
	}
	prefixed := map[string]bool{}
	for _, name := range db.catalog.PrefixKeyedUniqueIndexes(tableName) {
		prefixed[name] = true
	}
	for _, idx := range db.catalog.GetTableIndexes(tableName) {
		if idx.Unique {
			index := ""
			if prefixed[idx.Name] {
				index = idx.Name
			}
			add(idx.Columns, index)
		}
	}
	return targets, indexes
}

// upsertPrefixConflict matches the row holding the key an upsert row takes
// in the prefix-keyed unique index named index: its values evaluated and
// converted as the INSERT stores them. nil when a key column is not given,
// is NULL or cannot be evaluated alone.
func (db *DB) upsertPrefixConflict(ctx context.Context, table *catalog.TableDef, index string, cols []string, colPos map[string]int, row []query.Expression, args []interface{}) query.Expression {
	values := make(map[string]interface{}, len(cols))
	for _, name := range cols {
		pos, ok := colPos[strings.ToLower(name)]
		ci := table.GetColumnIndex(name)
		if !ok || pos >= len(row) || ci < 0 {
			return nil
		}
		v, err := db.evaluateStandalone(ctx, row[pos], args)
		if err != nil || v == nil {
			return nil
		}
		if v, err = catalog.ColumnStoredValue(&table.Columns[ci], v); err != nil || v == nil {
			return nil
		}
		values[strings.ToLower(name)] = v
	}
	where, ok := db.catalog.UniqueIndexKeyMatch(table.Name, index, values)
	if !ok {
		return nil
	}
	return where
}

func substituteUpsertValuesInSetClauses(set []*query.SetClause, colPos map[string]int, row []query.Expression, alias upsertAlias) ([]*query.SetClause, error) {
	result := make([]*query.SetClause, len(set))
	for i, clause := range set {
		newClause := *clause
		value, err := substituteUpsertValuesExpr(clause.Value, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		newClause.Value = value
		result[i] = &newClause
	}
	return result, nil
}

func substituteUpsertValuesExpr(expr query.Expression, colPos map[string]int, row []query.Expression, alias upsertAlias) (query.Expression, error) {
	if expr == nil {
		return nil, nil
	}

	switch e := expr.(type) {
	case *query.QualifiedIdentifier:
		// EXCLUDED.col (PostgreSQL/SQLite ON CONFLICT) names the row proposed
		// for insertion, like MySQL's VALUES(col). Left alone it bound to the
		// target table and silently read the existing row instead.
		if isUpsertRowRef(e.Table, alias) {
			if v, ok := alias.aliasColumnValue(e.Column, row); ok && alias.name != "" && strings.EqualFold(e.Table, alias.name) {
				return v, nil
			}
			return upsertProposedValueOf(e.Table, e.Column, colPos, row, alias)
		}
		return query.CloneExpression(e), nil
	case *query.Identifier:
		// A column alias of the row alias, AS new(a, b), names the
		// proposed value at its position.
		if v, ok := alias.aliasColumnValue(e.Name, row); ok {
			return v, nil
		}
		return query.CloneExpression(e), nil
	case *query.ColumnRef:
		if isUpsertRowRef(e.Table, alias) {
			return upsertProposedValueOf(e.Table, e.Column, colPos, row, alias)
		}
		return query.CloneExpression(e), nil
	case *query.FunctionCall:
		if strings.EqualFold(e.Name, "VALUES") {
			if len(e.Args) != 1 {
				return nil, fmt.Errorf("VALUES() in ON DUPLICATE KEY UPDATE requires one column argument")
			}
			col, ok := upsertValuesColumnName(e.Args[0])
			if !ok {
				return nil, fmt.Errorf("VALUES() in ON DUPLICATE KEY UPDATE requires a column argument")
			}
			pos, ok := colPos[strings.ToLower(col)]
			if !ok || pos >= len(row) {
				if d, isDefault := alias.defaults[strings.ToLower(col)]; isDefault {
					return query.CloneExpression(d), nil // MySQL: the column's default
				}
				return nil, fmt.Errorf("VALUES(%s) column not present in inserted values", col)
			}
			return alias.proposed(row, pos), nil
		}
		args := make([]query.Expression, len(e.Args))
		for i, arg := range e.Args {
			v, err := substituteUpsertValuesExpr(arg, colPos, row, alias)
			if err != nil {
				return nil, err
			}
			args[i] = v
		}
		orderBy, err := substituteUpsertValuesOrderBy(e.OrderBy, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		filter, err := substituteUpsertValuesExpr(e.Filter, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.FunctionCall{Name: e.Name, Args: args, Distinct: e.Distinct, OrderBy: orderBy, Filter: filter}, nil
	case *query.BinaryExpr:
		left, err := substituteUpsertValuesExpr(e.Left, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		right, err := substituteUpsertValuesExpr(e.Right, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.BinaryExpr{Left: left, Operator: e.Operator, Right: right}, nil
	case *query.UnaryExpr:
		v, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.UnaryExpr{Operator: e.Operator, Expr: v}, nil
	case *query.CaseExpr:
		newCase := &query.CaseExpr{}
		var err error
		if e.Expr != nil {
			newCase.Expr, err = substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
			if err != nil {
				return nil, err
			}
		}
		newCase.Whens = make([]*query.WhenClause, len(e.Whens))
		for i, when := range e.Whens {
			cond, err := substituteUpsertValuesExpr(when.Condition, colPos, row, alias)
			if err != nil {
				return nil, err
			}
			res, err := substituteUpsertValuesExpr(when.Result, colPos, row, alias)
			if err != nil {
				return nil, err
			}
			newCase.Whens[i] = &query.WhenClause{Condition: cond, Result: res}
		}
		if e.Else != nil {
			newCase.Else, err = substituteUpsertValuesExpr(e.Else, colPos, row, alias)
			if err != nil {
				return nil, err
			}
		}
		return newCase, nil
	case *query.BetweenExpr:
		ex, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		lower, err := substituteUpsertValuesExpr(e.Lower, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		upper, err := substituteUpsertValuesExpr(e.Upper, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.BetweenExpr{Expr: ex, Lower: lower, Upper: upper, Not: e.Not}, nil
	case *query.InExpr:
		ex, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		list := make([]query.Expression, len(e.List))
		for i, item := range e.List {
			v, err := substituteUpsertValuesExpr(item, colPos, row, alias)
			if err != nil {
				return nil, err
			}
			list[i] = v
		}
		return &query.InExpr{Expr: ex, List: list, Not: e.Not, Subquery: e.Subquery, Compare: e.Compare, All: e.All}, nil
	case *query.LikeExpr:
		ex, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		pattern, err := substituteUpsertValuesExpr(e.Pattern, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		escape, err := substituteUpsertValuesExpr(e.Escape, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.LikeExpr{Expr: ex, Pattern: pattern, Not: e.Not, Escape: escape}, nil
	case *query.IsNullExpr:
		ex, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.IsNullExpr{Expr: ex, Not: e.Not}, nil
	case *query.CastExpr:
		ex, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		cp := *e
		cp.Expr = ex
		return &cp, nil
	case *query.AliasExpr:
		ex, err := substituteUpsertValuesExpr(e.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.AliasExpr{Expr: ex, Alias: e.Alias}, nil
	case *query.JSONPathExpr:
		col, err := substituteUpsertValuesExpr(e.Column, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.JSONPathExpr{Column: col, Path: e.Path, AsText: e.AsText}, nil
	case *query.JSONContainsExpr:
		col, err := substituteUpsertValuesExpr(e.Column, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		val, err := substituteUpsertValuesExpr(e.Value, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.JSONContainsExpr{Column: col, Value: val}, nil
	case *query.SubqueryExpr:
		q, err := upsertValuesInQuery(e.Query, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.SubqueryExpr{Query: q}, nil
	case *query.ExistsExpr:
		q, err := upsertValuesInQuery(e.Subquery, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		return &query.ExistsExpr{Subquery: q, Not: e.Not}, nil
	default:
		return query.CloneExpression(expr), nil
	}
}

// upsertValuesInQuery returns a copy of a subquery of an ON DUPLICATE KEY
// UPDATE value with its VALUES(col) calls replaced as MySQL 8.4 evaluates
// them: the proposed value in its WHERE and other clauses (`(SELECT
// COUNT(*) FROM t1 WHERE t1.a > VALUES(b))`), NULL in its select list
// (`(SELECT VALUES(a) + 2 FROM t1)` is NULL). Both failed with "unknown
// function: VALUES". Its column names are the subquery's own, so only
// VALUES() is replaced.
func upsertValuesInQuery(q *query.SelectStmt, colPos map[string]int, row []query.Expression, alias upsertAlias) (*query.SelectStmt, error) {
	if q == nil {
		return nil, nil
	}
	cp, ok := query.CloneStatement(q).(*query.SelectStmt)
	if !ok {
		return q, nil
	}
	var walkErr error
	var walk func(v reflect.Value)
	walk = func(v reflect.Value) {
		if walkErr != nil {
			return
		}
		switch v.Kind() {
		case reflect.Interface:
			if v.IsNil() {
				return
			}
			if fc, isCall := v.Interface().(*query.FunctionCall); isCall && strings.EqualFold(fc.Name, "VALUES") && v.Type() == expressionType && v.CanSet() {
				val, err := substituteUpsertValuesExpr(fc, colPos, row, alias)
				if err != nil {
					walkErr = err
					return
				}
				v.Set(reflect.ValueOf(&val).Elem())
				return
			}
			walk(v.Elem())
		case reflect.Pointer:
			if !v.IsNil() {
				walk(v.Elem())
			}
		case reflect.Struct:
			for i := 0; i < v.NumField(); i++ {
				if v.Type().Field(i).IsExported() {
					walk(v.Field(i))
				}
			}
		case reflect.Slice:
			for i := 0; i < v.Len(); i++ {
				walk(v.Index(i))
			}
		}
	}
	selectList := cp.Columns
	cp.Columns = nil
	walk(reflect.ValueOf(cp))
	cp.Columns = selectList
	nullCalls := func(e query.Expression) query.Expression {
		holder := struct{ E query.Expression }{e}
		var nwalk func(v reflect.Value)
		nwalk = func(v reflect.Value) {
			switch v.Kind() {
			case reflect.Interface:
				if v.IsNil() {
					return
				}
				if fc, isCall := v.Interface().(*query.FunctionCall); isCall && strings.EqualFold(fc.Name, "VALUES") && v.Type() == expressionType && v.CanSet() {
					var null query.Expression = &query.NullLiteral{}
					v.Set(reflect.ValueOf(&null).Elem())
					return
				}
				nwalk(v.Elem())
			case reflect.Pointer:
				if !v.IsNil() {
					nwalk(v.Elem())
				}
			case reflect.Struct:
				for i := 0; i < v.NumField(); i++ {
					if v.Type().Field(i).IsExported() {
						nwalk(v.Field(i))
					}
				}
			case reflect.Slice:
				for i := 0; i < v.Len(); i++ {
					nwalk(v.Index(i))
				}
			}
		}
		nwalk(reflect.ValueOf(&holder).Elem())
		return holder.E
	}
	for i, col := range cp.Columns {
		cp.Columns[i] = nullCalls(col)
	}
	return cp, walkErr
}

func substituteUpsertValuesOrderBy(orderBy []*query.OrderByExpr, colPos map[string]int, row []query.Expression, alias upsertAlias) ([]*query.OrderByExpr, error) {
	if len(orderBy) == 0 {
		return nil, nil
	}
	out := make([]*query.OrderByExpr, len(orderBy))
	for i, ob := range orderBy {
		if ob == nil {
			continue
		}
		expr, err := substituteUpsertValuesExpr(ob.Expr, colPos, row, alias)
		if err != nil {
			return nil, err
		}
		copied := *ob
		copied.Expr = expr
		out[i] = &copied
	}
	return out, nil
}

// upsertProposedValue returns the inserted-row expression for column col.
// isUpsertRowRef reports whether table names the row proposed for
// insertion: EXCLUDED, or the INSERT's row alias (VALUES (...) AS alias).
func isUpsertRowRef(table string, alias upsertAlias) bool {
	return strings.EqualFold(table, "excluded") || (alias.name != "" && strings.EqualFold(table, alias.name))
}

// upsertAlias is the INSERT's row alias and its column aliases (lower
// case, to their position in the inserted row).
type upsertAlias struct {
	name string
	cols map[string]int
	// json marks positions of the inserted row that go to JSON columns:
	// their proposed values are read as JSON (jsonProposed), so
	// JSON_OBJECT('k', VALUES(j)) embeds the document rather than a string.
	json map[int]bool
	// defaults are the default expressions of the table's columns the
	// INSERT leaves out: MySQL's VALUES(c) of such a column is its default.
	defaults map[string]query.Expression
}

// withDefaults returns a with the defaults of table's columns colPos
// lacks (NULL when a column has none; generated columns are left out).
func (a upsertAlias) withDefaults(db *DB, table *catalog.TableDef, tableName string, colPos map[string]int) upsertAlias {
	for _, c := range table.Columns {
		if c.Hidden || c.Generated != "" {
			continue
		}
		if _, given := colPos[strings.ToLower(c.Name)]; given {
			continue
		}
		v, err := db.columnDefaultValue(tableName, c.Name)
		if err != nil || v == nil {
			v = &query.NullLiteral{}
		}
		if a.defaults == nil {
			a.defaults = map[string]query.Expression{}
		}
		a.defaults[strings.ToLower(c.Name)] = v
	}
	return a
}

// withJSONColumns returns a with the positions of colPos that name JSON
// columns of table marked.
func (a upsertAlias) withJSONColumns(table *catalog.TableDef, colPos map[string]int) upsertAlias {
	for _, c := range table.Columns {
		if !strings.EqualFold(c.Type, "JSON") {
			continue
		}
		if pos, ok := colPos[strings.ToLower(c.Name)]; ok {
			if a.json == nil {
				a.json = map[int]bool{}
			}
			a.json[pos] = true
		}
	}
	return a
}

// proposed returns the inserted row's expression at pos, read as JSON
// when it goes to a JSON column: MySQL's VALUES(j) and new.j of a JSON
// column are JSON values.
func (a upsertAlias) proposed(row []query.Expression, pos int) query.Expression {
	v := query.CloneExpression(row[pos])
	if a.json[pos] {
		return &query.CastExpr{Expr: v, DataType: query.TokenJSON, TypeName: "JSON", Length: -1, Scale: -1}
	}
	return v
}

func newUpsertAlias(oc *query.OnConflictClause) upsertAlias {
	a := upsertAlias{name: oc.RowAlias}
	if len(oc.RowColumns) > 0 {
		a.cols = make(map[string]int, len(oc.RowColumns))
		for i, c := range oc.RowColumns {
			a.cols[strings.ToLower(c)] = i
		}
	}
	return a
}

// aliasColumnValue is the proposed value a column alias names, ok false
// when name is not one.
func (a upsertAlias) aliasColumnValue(name string, row []query.Expression) (query.Expression, bool) {
	pos, ok := a.cols[strings.ToLower(name)]
	if !ok || pos >= len(row) {
		return nil, false
	}
	return a.proposed(row, pos), true
}

// upsertProposedValueOf is qualifier.col of the proposed row: EXCLUDED.col
// or row_alias.col. A column the INSERT leaves out is its default for
// EXCLUDED, and MySQL's 1054 for a row alias (new.c names only the
// inserted columns).
func upsertProposedValueOf(qualifier, col string, colPos map[string]int, row []query.Expression, alias upsertAlias) (query.Expression, error) {
	pos, ok := colPos[strings.ToLower(col)]
	if !ok || pos >= len(row) {
		if alias.name != "" && strings.EqualFold(qualifier, alias.name) {
			return nil, fmt.Errorf("Unknown column '%s.%s' in 'field list'", qualifier, col) //nolint:staticcheck // MySQL's message (1054)
		}
		if d, isDefault := alias.defaults[strings.ToLower(col)]; isDefault {
			return query.CloneExpression(d), nil
		}
		return nil, fmt.Errorf("EXCLUDED.%s column not present in inserted values", col)
	}
	return alias.proposed(row, pos), nil
}

func upsertValuesColumnName(expr query.Expression) (string, bool) {
	switch e := expr.(type) {
	case *query.Identifier:
		return e.Name, true
	case *query.QualifiedIdentifier:
		return e.Column, true
	case *query.ColumnRef:
		return e.Column, e.Column != ""
	default:
		return "", false
	}
}

// isUniqueConflictError reports whether err is a primary-key/unique violation
// from the insert path (used to trigger ON CONFLICT DO UPDATE).
func isUniqueConflictError(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "UNIQUE constraint failed") || strings.Contains(s, "duplicate primary key")
}

// executeUpdate executes UPDATE
func (db *DB) executeUpdate(ctx context.Context, stmt *query.UpdateStmt, args []interface{}) (Result, error) {
	if stmt.Ignore {
		if res, handled, err := db.executeUpdateIgnore(ctx, stmt, args); handled || err != nil {
			return res, err
		}
	}
	var changed int64
	lastInsertID, rowsAffected, err := db.catalog.Update(catalog.WithChangedRowsCounter(ctx, &changed), stmt, args)
	if err != nil {
		return Result{}, err
	}
	return Result{LastInsertID: lastInsertID, RowsAffected: rowsAffected, rowsChanged: changed, changedKnown: true}, nil
}

// executeDelete executes DELETE
func (db *DB) executeDelete(ctx context.Context, stmt *query.DeleteStmt, args []interface{}) (Result, error) {
	if stmt.Ignore {
		if res, handled, err := db.executeDeleteIgnore(ctx, stmt, args); handled || err != nil {
			return res, err
		}
	}
	lastInsertID, rowsAffected, err := db.catalog.Delete(ctx, stmt, args)
	if err != nil {
		return Result{}, err
	}
	return Result{LastInsertID: lastInsertID, RowsAffected: rowsAffected}, nil
}

// executeInsertReturning executes INSERT with RETURNING clause
func (db *DB) executeInsertReturning(ctx context.Context, stmt *query.InsertStmt, args []interface{}) (*Rows, error) {
	// Capture this statement's RETURNING results with statement affinity:
	// reading the catalog-global slot after execution returns another
	// concurrent statement's rows whenever one interleaves between this
	// statement's write and its read.
	capture := &catalog.ReturningCapture{}
	ctx = catalog.WithReturningCapture(ctx, capture)
	if _, _, err := db.catalog.Insert(ctx, stmt, args); err != nil {
		// RETURNING changes the result shape, not the conflict policy.
		if stmt.ConflictAction == query.ConflictRollback && db.catalog.IsTransactionActive() {
			if rbErr := db.rollbackExplicitTransaction(); rbErr != nil {
				err = fmt.Errorf("%w; rollback failed: %v", err, rbErr)
			}
		}
		return nil, err
	}
	returningRows, returningCols := capture.Results()

	if len(returningRows) == 0 {
		return &Rows{rows: nil, columns: returningCols}, nil
	}

	return &Rows{rows: returningRows, columns: returningCols}, nil
}

// executeUpdateReturning executes UPDATE with RETURNING clause
func (db *DB) executeUpdateReturning(ctx context.Context, stmt *query.UpdateStmt, args []interface{}) (*Rows, error) {
	// Statement-affinity capture — see executeInsertReturning.
	capture := &catalog.ReturningCapture{}
	ctx = catalog.WithReturningCapture(ctx, capture)
	if _, _, err := db.catalog.Update(ctx, stmt, args); err != nil {
		return nil, err
	}
	returningRows, returningCols := capture.Results()

	if len(returningRows) == 0 {
		return &Rows{rows: nil, columns: returningCols}, nil
	}

	return &Rows{rows: returningRows, columns: returningCols}, nil
}

// executeDeleteReturning executes DELETE with RETURNING clause
func (db *DB) executeDeleteReturning(ctx context.Context, stmt *query.DeleteStmt, args []interface{}) (*Rows, error) {
	// Statement-affinity capture — see executeInsertReturning.
	capture := &catalog.ReturningCapture{}
	ctx = catalog.WithReturningCapture(ctx, capture)
	if _, _, err := db.catalog.Delete(ctx, stmt, args); err != nil {
		return nil, err
	}
	returningRows, returningCols := capture.Results()

	if len(returningRows) == 0 {
		return &Rows{rows: nil, columns: returningCols}, nil
	}

	return &Rows{rows: returningRows, columns: returningCols}, nil
}

// dataChangeQueryKey marks a query a data change runs for itself (the rows
// an UPDATE ... LIMIT picks, an INSERT's WITH query): it keeps the
// statement's strictness (catalog.BindStrictDivision), so a conversion
// strict mode refuses fails the statement there too.
type dataChangeQueryKey struct{}

func withinDataChange(ctx context.Context) context.Context {
	return context.WithValue(ctx, dataChangeQueryKey{}, true)
}

// limitedDMLWhere implements MySQL's single-table UPDATE/DELETE ... ORDER BY
// ... LIMIT n: it selects the primary keys of the rows the statement picks
// and returns where narrowed to them. The original condition is kept, so a
// row changed in between no longer matches.
func (db *DB) limitedDMLWhere(ctx context.Context, table, alias string, where query.Expression, orderBy []*query.OrderByExpr, limit query.Expression, args []interface{}, del bool) (query.Expression, error) {
	tdef, err := db.catalog.GetTable(table)
	if err != nil {
		return nil, err
	}
	if len(tdef.PrimaryKey) == 0 {
		// No key to name the picked rows by: match them by their values.
		pred, err := db.catalog.LimitedRowsPredicate(table, alias, where, orderBy, limit, args)
		if err != nil {
			return nil, err
		}
		if where == nil {
			return pred, nil
		}
		return &query.BinaryExpr{Left: where, Operator: query.TokenAnd, Right: pred}, nil
	}
	cols := make([]query.Expression, len(tdef.PrimaryKey))
	for i, c := range tdef.PrimaryKey {
		cols[i] = &query.Identifier{Name: c}
	}
	unbind := catalog.BindRowPick()
	if del {
		unbind = catalog.BindDeleteRowPick()
	}
	rows, err := db.query(withinDataChange(ctx), "", &query.SelectStmt{
		Columns: cols,
		From:    &query.TableRef{Name: table, Alias: alias},
		Where:   where,
		OrderBy: orderBy,
		Limit:   limit,
	}, args)
	unbind()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var keys query.Expression
	// A single-column key is named by `pk IN (...)`, which the index
	// selection serves from the table keys before any other conjunct
	// (primaryKeyConjunct); an OR of equalities left the WHERE's own index
	// in charge, so `DELETE ... WHERE status = ? ORDER BY id LIMIT 50`
	// evaluated the 50-way OR on every row with that status (0.5 s).
	var pkList []query.Expression
	single := len(tdef.PrimaryKey) == 1
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		if single && vals[0] != nil {
			pkList = append(pkList, valueToLiteralExpr(vals[0]))
			continue
		}
		var match query.Expression
		for i, c := range tdef.PrimaryKey {
			eq := &query.BinaryExpr{Left: &query.Identifier{Name: c}, Operator: query.TokenEq, Right: valueToLiteralExpr(vals[i])}
			if match == nil {
				match = eq
			} else {
				match = &query.BinaryExpr{Left: match, Operator: query.TokenAnd, Right: eq}
			}
		}
		if keys == nil {
			keys = match
		} else {
			keys = &query.BinaryExpr{Left: keys, Operator: query.TokenOr, Right: match}
		}
	}
	if len(pkList) > 0 {
		in := query.Expression(&query.InExpr{Expr: &query.Identifier{Name: tdef.PrimaryKey[0]}, List: pkList})
		if keys == nil {
			keys = in
		} else {
			keys = &query.BinaryExpr{Left: keys, Operator: query.TokenOr, Right: in}
		}
	}
	if keys == nil {
		return &query.BooleanLiteral{Value: false}, nil
	}
	if where == nil {
		return keys, nil
	}
	return &query.BinaryExpr{Left: where, Operator: query.TokenAnd, Right: keys}, nil
}

// checkDMLOrderBy refuses an ORDER BY of a single-table UPDATE or DELETE
// without LIMIT that names a column the table does not have, as MySQL does
// (1054 "Unknown column 'x' in 'order clause'"). Without LIMIT the order
// does not change which rows are written, so it was dropped unread and
// `DELETE FROM t ORDER BY typo` deleted every row.
func (db *DB) checkDMLOrderBy(table, alias string, orderBy []*query.OrderByExpr) error {
	if len(orderBy) == 0 {
		return nil
	}
	def, err := db.catalog.GetTable(table)
	if err != nil {
		return nil //nolint:nilerr // the statement itself reports a missing table
	}
	var bad string
	for _, ob := range orderBy {
		visitUpsertColumns(ob.Expr, func(qualifier, column string) {
			if bad != "" || strings.HasPrefix(column, "@") {
				return
			}
			name := column
			if qualifier != "" {
				name = qualifier + "." + column
				if !strings.EqualFold(qualifier, table) && !strings.EqualFold(qualifier, alias) {
					bad = name
					return
				}
			}
			if def.GetColumnIndex(column) < 0 {
				bad = name
			}
		})
	}
	if bad != "" {
		return fmt.Errorf("Unknown column '%s' in 'order clause'", bad) //nolint:staticcheck // MySQL's message (1054)
	}
	return nil
}

// resolveDMLOrderLimit rewrites an UPDATE or DELETE with ORDER BY/LIMIT
// into one restricted to the picked rows; other statements are returned
// unchanged. ORDER BY without LIMIT does not change which rows match.
func (db *DB) resolveDMLOrderLimit(ctx context.Context, stmt query.Statement, args []interface{}) (query.Statement, error) {
	stmt, err := db.materializeWith(ctx, stmt, args)
	if err != nil {
		return nil, err
	}
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		if s.From == nil && len(s.Joins) == 0 {
			if err := db.checkDMLWhere(s.Table, s.Alias, s.Where); err != nil {
				return nil, err
			}
			if err := db.checkDMLSet(s.Table, s.Alias, s.Set); err != nil {
				return nil, err
			}
		} else if err := checkWhereAggregates(s.Where); err != nil {
			return nil, err
		}
		if s.Limit == nil {
			if s.From == nil && len(s.Joins) == 0 {
				if err := db.checkDMLOrderBy(s.Table, s.Alias, s.OrderBy); err != nil {
					return nil, err
				}
			}
			return stmt, nil
		}
		where, err := db.limitedDMLWhere(ctx, s.Table, s.Alias, s.Where, s.OrderBy, s.Limit, args, false)
		if err != nil {
			return nil, err
		}
		cp := *s
		// ORDER BY stays: the rows are written in its order.
		cp.Where, cp.Limit = where, nil
		return &cp, nil
	case *query.DeleteStmt:
		if len(s.Using) == 0 && len(s.Joins) == 0 {
			if err := db.checkDMLWhere(s.Table, s.Alias, s.Where); err != nil {
				return nil, err
			}
		} else if err := checkWhereAggregates(s.Where); err != nil {
			return nil, err
		}
		if s.Limit == nil {
			if len(s.Using) == 0 && len(s.Joins) == 0 {
				if err := db.checkDMLOrderBy(s.Table, s.Alias, s.OrderBy); err != nil {
					return nil, err
				}
			}
			return stmt, nil
		}
		where, err := db.limitedDMLWhere(ctx, s.Table, s.Alias, s.Where, s.OrderBy, s.Limit, args, true)
		if err != nil {
			return nil, err
		}
		cp := *s
		// ORDER BY stays: the rows are deleted in its order.
		cp.Where, cp.Limit = where, nil
		return &cp, nil
	}
	return stmt, nil
}

// resolveInsertCTE runs the WITH ... SELECT source of an INSERT (MySQL's
// INSERT ... WITH and WITH ... INSERT) and returns the INSERT with its
// rows as VALUES. Keep the projection of an empty source so INSERT SELECT
// still validates the destination and produces RETURNING metadata.
func (db *DB) resolveInsertCTE(ctx context.Context, stmt *query.InsertStmt, args []interface{}) (*query.InsertStmt, error) {
	if stmt.WithSelect == nil {
		return stmt, nil
	}
	rows, err := db.query(withinDataChange(ctx), "", stmt.WithSelect, args)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := rows.Columns()
	var values [][]query.Expression
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		exprs := make([]query.Expression, len(vals))
		for i, v := range vals {
			exprs[i] = valueToLiteralExpr(v)
		}
		values = append(values, exprs)
	}
	cp := *stmt
	cp.WithSelect = nil
	cp.Values = values
	if len(values) == 0 {
		cp.Select = emptyLiteralSelect(cols)
	}
	return &cp, nil
}

// materializeWith runs the WITH RECURSIVE CTEs of an UPDATE or DELETE
// (Metabase's migration: `WITH RECURSIVE Ancestors (...) AS (...) UPDATE
// collection JOIN Ancestors ...`, refused before) and returns a copy of the
// statement whose references to them read their materialized rows. Each
// CTE runs as `WITH RECURSIVE <CTEs up to it> SELECT * FROM cte` through
// the catalog's CTE execution; its rows become a derived table of literal
// rows (balancedUnionAll). A statement without CTEs is returned as is.
func (db *DB) materializeWith(ctx context.Context, stmt query.Statement, args []interface{}) (query.Statement, error) {
	var with *query.SelectStmtWithCTE
	switch s := stmt.(type) {
	case *query.UpdateStmt:
		with = s.With
	case *query.DeleteStmt:
		with = s.With
	}
	if with == nil || len(with.CTEs) == 0 {
		return stmt, nil
	}
	cp := query.CloneStatement(stmt)
	switch s := cp.(type) {
	case *query.UpdateStmt:
		s.With = nil
	case *query.DeleteStmt:
		s.With = nil
	}
	defs := make([]*query.CTEDef, 0, len(with.CTEs))
	for i, cte := range with.CTEs {
		run := &query.SelectStmtWithCTE{
			CTEs:        with.CTEs[:i+1],
			IsRecursive: with.IsRecursive,
			Select: &query.SelectStmt{
				Columns: []query.Expression{&query.StarExpr{}},
				From:    &query.TableRef{Name: cte.Name},
			},
		}
		cols, rows, err := db.catalog.ExecuteCTEWithContext(ctx, run, args)
		if err != nil {
			return nil, fmt.Errorf("CTE %s: %w", cte.Name, err)
		}
		defs = append(defs, &query.CTEDef{Name: cte.Name, Query: literalRowsQuery(cols, rows)})
	}
	if err := query.InlineCTEs(cp, defs); err != nil {
		return nil, err
	}
	return cp, nil
}

func literalRowSelect(cols []string, values []interface{}) *query.SelectStmt {
	sel := &query.SelectStmt{Columns: make([]query.Expression, len(cols))}
	for i, name := range cols {
		var v interface{}
		if i < len(values) {
			v = values[i]
		}
		sel.Columns[i] = &query.AliasExpr{Expr: valueToLiteralExpr(v), Alias: name}
	}
	return sel
}

func emptyLiteralSelect(cols []string) *query.SelectStmt {
	empty := literalRowSelect(cols, nil)
	empty.Where = &query.BooleanLiteral{Value: false}
	return empty
}

// literalRowsQuery returns a query producing rows under cols: no rows is
// a SELECT of NULLs with a false WHERE.
func literalRowsQuery(cols []string, rows [][]interface{}) query.Statement {
	if len(rows) == 0 {
		return emptyLiteralSelect(cols)
	}
	selects := make([]query.Statement, len(rows))
	for i, r := range rows {
		selects[i] = literalRowSelect(cols, r)
	}
	return balancedUnionAll(selects)
}

// balancedUnionAll joins statements with UNION ALL as a balanced tree, so
// evaluating it recurses log(n) deep rather than n.
func balancedUnionAll(stmts []query.Statement) query.Statement {
	if len(stmts) == 1 {
		return stmts[0]
	}
	mid := len(stmts) / 2
	return &query.UnionStmt{Left: balancedUnionAll(stmts[:mid]), Right: balancedUnionAll(stmts[mid:]), All: true}
}

// hasBeforeInsertTrigger reports whether table has a BEFORE INSERT trigger.
func (db *DB) hasBeforeInsertTrigger(table string) bool {
	for _, tr := range db.catalog.GetTriggersForTable(table, "INSERT") {
		if strings.EqualFold(tr.Time, "BEFORE") {
			return true
		}
	}
	return false
}

// upsertProposedRow maps the catalog's full candidate to literals for
// conflict lookup and update expressions. A nil row probes names only.
func (db *DB) upsertProposedRow(stmt *query.InsertStmt, table *catalog.TableDef, values []interface{}) (map[string]int, []query.Expression, upsertAlias) {
	pos := make(map[string]int, len(table.Columns))
	row := make([]query.Expression, len(table.Columns))
	for i, col := range table.Columns {
		pos[strings.ToLower(col.Name)] = i
		var v interface{}
		if i < len(values) {
			v = values[i]
		}
		if s, ok := v.(fmt.Stringer); ok {
			v = s.String() // scanned text (catalog.StringBox)
		}
		row[i] = valueToLiteralExpr(v)
	}
	alias := newUpsertAlias(stmt.OnConflict).withJSONColumns(table, pos).withDefaults(db, table, stmt.Table, pos)
	return pos, row, alias
}

// upsertUnknownTarget refuses an ON DUPLICATE KEY UPDATE assignment to a
// column the table lacks, or qualified by another table, before any row
// is written (MySQL's 1054); it was ignored, and so were rows that
// conflicted.
func upsertUnknownTarget(stmt *query.InsertStmt, table *catalog.TableDef) error {
	for _, set := range stmt.OnConflict.DoUpdate {
		q := set.Table
		known := q == "" || strings.EqualFold(q, stmt.Table) || strings.HasSuffix(strings.ToLower(q), "."+strings.ToLower(stmt.Table))
		if known && table.GetColumnIndex(set.Column) >= 0 {
			continue
		}
		name := set.Column
		if q != "" {
			name = q + "." + name
		}
		return fmt.Errorf("Unknown column '%s' in 'field list'", name) //nolint:staticcheck // MySQL's message (1054)
	}
	return nil
}
