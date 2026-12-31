package catalog

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// AlterTableModifyColumn implements MySQL's ALTER TABLE ... MODIFY COLUMN
// (stmt.Action "MODIFY": stmt.Column is the new definition of the column
// named stmt.Column.Name) and ALTER COLUMN ... SET DEFAULT / DROP DEFAULT
// (Action "SET_DEFAULT" / "DROP_DEFAULT", stmt.OldName names the column).
//
// Existing values are converted to the new type and must satisfy its NOT
// NULL, CHECK and (newly added) UNIQUE constraints, else nothing changes.
// The column keeps its primary key membership and its UNIQUE flag, as MySQL
// keeps a column's keys across MODIFY; making a column part of the primary
// key is not supported. Changed rows are rewritten and the table's indexes
// rebuilt; rolling back a transaction restores columns, rows and indexes.
func (c *Catalog) AlterTableModifyColumn(stmt *query.AlterTableStmt) (err error) {
	if err := validateDeclaredTypeIn(&stmt.Column, unknownTableCollation, c.storedTableCollation(stmt.Table)); err != nil {
		return err
	}
	// Exclusive against DML statements and commits (see schemaSeq); lock
	// order forUpdateMu -> c.mu.
	endDDL := c.beginTableDDL(stmt.Table)
	defer func() { endDDL(err == nil) }()
	// The rows are rewritten: readers see it whole.
	defer c.beginApply([]string{stmt.Table})()
	return c.runColumnDDL(func(p *columnDDLPhase) error { return c.alterTableModifyColumnPhased(stmt, p) })
}

// alterTableModifyColumnPhased is AlterTableModifyColumn's body
// (runColumnDDL).
func (c *Catalog) alterTableModifyColumnPhased(stmt *query.AlterTableStmt, p *columnDDLPhase) (err error) {
	table, exists := c.tables[stmt.Table]
	if !exists {
		return ErrTableNotFound
	}
	name := stmt.Column.Name
	if stmt.Action != "MODIFY" {
		name = stmt.OldName
	}
	idx := -1
	for i, col := range table.Columns {
		if strings.EqualFold(col.Name, name) {
			idx = i
			break
		}
	}
	if idx < 0 {
		return fmt.Errorf("column %s not found in table %s", name, stmt.Table)
	}
	old := table.Columns[idx]
	if stmt.Action == "CHANGE" && !strings.EqualFold(stmt.Column.Name, old.Name) {
		// SET/DROP DEFAULT leave stmt.Column.Name empty: they keep the
		// name, and MySQL allows them on a column a generated one reads.
		if err := partitionColumnInUseError(table, old.Name); err != nil {
			return err // 3855: the partitioning would read a missing column
		}
		if err := ensureColumnNotUsedByGenerated(table, old.Name); err != nil {
			return err
		}
	}

	newCol := old
	switch stmt.Action {
	case "MODIFY":
		if stmt.Column.PrimaryKey && !old.PrimaryKey && !containsFold(table.PrimaryKey, old.Name) {
			return fmt.Errorf("ALTER TABLE MODIFY cannot add column %s to the primary key", old.Name)
		}
		colDefault := columnDefault(&stmt.Column)
		newCol = ColumnDef{
			Name:              old.Name,
			Type:              tokenTypeToColumnType(stmt.Column.Type),
			SQLType:           stmt.Column.SQLType,
			Comment:           stmt.Column.Comment,
			NotNull:           stmt.Column.NotNull,
			Unique:            old.Unique || stmt.Column.Unique,
			PrimaryKey:        old.PrimaryKey,
			AutoIncrement:     stmt.Column.AutoIncrement,
			Default:           exprToSQL(colDefault),
			DefaultIsExpr:     stmt.Column.DefaultParenthesized,
			CheckStr:          exprToSQL(stmt.Column.Check),
			CheckName:         stmt.Column.CheckName,
			Check:             stmt.Column.Check,
			defaultExpr:       colDefault,
			OnUpdate:          exprToSQL(stmt.Column.OnUpdate),
			onUpdateExpr:      stmt.Column.OnUpdate,
			Collation:         stmt.Column.Collation,
			ExplicitCollation: stmt.Column.Collation != "",
			Dimensions:        stmt.Column.Dimensions,
			Invisible:         stmt.Column.Invisible,
			SRID:              stmt.Column.SRID,
		}
		// MySQL: a MODIFY/CHANGE without COLLATE gives the column the
		// table's default collation.
		newCol.ForeignCharset = foreignCollation(newCol.Collation)
		newCol.Collation = normalizeCollation(newCol.Collation)
		if newCol.Collation == "" && table.Collation != "" && columnTakesCollation(&newCol) {
			newCol.Collation = table.Collation
			newCol.ForeignCharset = table.ForeignCharset
		}
		c.noteCollation([]ColumnDef{newCol})
		// A generated column may change its expression and type, keeping
		// its VIRTUAL/STORED kind, as in MySQL. A STORED generated column
		// may become an ordinary column (its values kept) and an ordinary
		// column a STORED one (computed); a VIRTUAL one either way, or a
		// change of kind, is MySQL's 3106.
		toGenerated, fromGenerated := stmt.Column.Generated != nil, old.generatedExpr != nil
		if (toGenerated && fromGenerated && generatedKind(&stmt.Column) != old.GeneratedKind && old.GeneratedKind != "") ||
			(toGenerated && !fromGenerated && generatedKind(&stmt.Column) != "STORED") ||
			(!toGenerated && fromGenerated && old.GeneratedKind != "STORED") {
			return fmt.Errorf("'Changing the STORED status' is not supported for generated columns.") //nolint:staticcheck // MySQL's message (3106)
		}
		if stmt.Column.Generated != nil {
			if err := c.generatedColumnAllowed(stmt.Column.Name, stmt.Column.Generated); err != nil {
				return err
			}
			if bad := unknownColumnIn(stmt.Column.Generated, table.Columns); bad != "" {
				return unknownGeneratedColumnError(bad)
			}
			gen, genExpr, gerr := generatedColumnSQL(&stmt.Column)
			if gerr != nil {
				return gerr
			}
			newCol.Generated, newCol.generatedExpr = gen, genExpr
			newCol.GeneratedKind = generatedKind(&stmt.Column)
			withNew := append([]ColumnDef(nil), table.Columns...)
			for i := range withNew {
				if strings.EqualFold(withNew[i].Name, old.Name) {
					withNew[i] = newCol
				}
			}
			if err := generatedColumnOrderError(withNew); err != nil {
				return err
			}
		}
		if newCol.PrimaryKey || containsFold(table.PrimaryKey, old.Name) {
			newCol.NotNull = true
		}
		if err := c.defaultExprAllowed(&newCol); err != nil {
			return err
		}
		if err := validateColumnDefault(&newCol); err != nil {
			return err
		}
	case "SET_DEFAULT":
		if old.Generated != "" {
			return errGeneratedColumnDefault
		}
		if updateSetSequential() && lobDefaultType(old.SQLType) {
			// MySQL refuses ALTER COLUMN SET DEFAULT on a TEXT, BLOB, JSON
			// or spatial column in every form and mode (NULL and DEFAULT
			// (expr) included), though CREATE TABLE takes DEFAULT (expr).
			return lobDefaultError(old.Name)
		}
		newCol.NoDefault = false
		newCol.Default = exprToSQL(stmt.Column.Default)
		newCol.DefaultIsExpr = stmt.Column.DefaultParenthesized
		newCol.defaultExpr = stmt.Column.Default
		if err := c.defaultExprAllowed(&newCol); err != nil {
			return err
		}
		if err := validateColumnDefault(&newCol); err != nil {
			return err
		}
	case "DROP_DEFAULT":
		newCol.Default = ""
		newCol.defaultExpr = nil
		newCol.NoDefault = !newCol.NotNull && !newCol.AutoIncrement && newCol.Generated == ""
	case "SET_VISIBILITY":
		if old.Hidden {
			return fmt.Errorf("column '%s' not found", old.Name)
		}
		newCol.Invisible = stmt.Column.Invisible
		if newCol.Invisible {
			c.invisibleColumns.Store(true)
			visible := 0
			for i := range table.Columns {
				if i != idx && !table.Columns[i].Invisible {
					visible++
				}
			}
			if visible == 0 {
				return fmt.Errorf("A table must have at least one visible column.") //nolint:staticcheck // MySQL's message (4028)
			}
		}
	default:
		return fmt.Errorf("unsupported column change: %s", stmt.Action)
	}

	newColumns := make([]ColumnDef, len(table.Columns))
	copy(newColumns, table.Columns)
	newColumns[idx] = newCol
	newTable := *table
	newTable.Columns = newColumns
	newTable.columnIndices = nil
	if err := c.foreignKeyTypesAfterChangeLocked(&newTable, newCol.Name); err != nil {
		return err
	}
	if stmt.CopyAlgorithm && !c.foreignKeyChecksOff() {
		if err := c.copyAlterForeignKeyLocked(table, &old, &newCol); err != nil {
			return err
		}
	}
	if err := c.keysAfterChangeLocked(&newTable, newCol.Name); err != nil {
		return err
	}
	if err := generatedAutoIncrementError(&newTable); err != nil {
		return err
	}

	// Changed rows are written addColumnChunk at a time while the scan
	// goes on, and their old values at the positions MODIFY changes are
	// kept for the undo (savedColumnValues); until the definition
	// changes, a failure puts them back.
	saved := &savedColumnValues{n: len(table.Columns), log: c.newRowValueLog()}
	var keys, vals [][]byte
	changedRows := 0
	rowsHandedOff, valuesHandedOff := false, false
	indexesRebuilt := false
	defer func() {
		if !valuesHandedOff {
			defer saved.close()
		}
		if err != nil && !rowsHandedOff && !saved.empty() {
			tree, _ := c.rowStoreLocked(table)
			if rerr := saved.restore(tree); rerr != nil {
				err = fmt.Errorf("%w; restoring rows failed: %v", err, rerr)
				return
			}
			if indexesRebuilt && c.tables[table.Name] == table {
				// The indexes follow the restored rows (a table dropped
				// meanwhile has no indexes left).
				if _, rerr := c.rebuildIndexesSharedLocked(table, true); rerr != nil {
					err = fmt.Errorf("%w; restoring indexes failed: %v", err, rerr)
				}
			}
		}
	}()
	// MODIFY making a column AUTO_INCREMENT numbers its NULL and 0 values
	// in key order from the largest value so far, as MySQL's table copy
	// does (NULL, 5, NULL, 0 become 1, 5, 6, 7); they were kept.
	numbering := newCol.AutoIncrement && !old.AutoIncrement
	var autoMax int64
	fromTemporal := temporalBaseType(old.SQLType)
	toNumber := numericBaseTypes[hintBaseType(strings.ToUpper(strings.TrimSpace(newCol.SQLType)))]
	dependents := generatedDependents(&newTable, idx)
	saved.positions = append([]int{idx}, dependents...)
	// A copying ALTER may zero other date columns (copiedZeroDateError).
	copies := stmt.CopyAlgorithm || columnTypeCopied(table, &old, &newCol)
	if copies {
		saved.positions = append(saved.positions, temporalColumnPositions(table, idx)...)
	}
	if tree, ok := c.rowStoreLocked(table); ok && stmt.Action == "MODIFY" {
		newlyUnique := newCol.Unique && !old.Unique
		seen := map[string]bool{}
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("failed to scan table for ALTER TABLE MODIFY: %w", err)
		}
		defer iter.Close()
		rowNum := 0
		for iter.HasNext() {
			key, data, err := iter.Next()
			if err != nil {
				return fmt.Errorf("failed to read row during ALTER TABLE MODIFY: %w", err)
			}
			vrow, err := decodeVersionedRow(data, len(table.Columns))
			if err != nil {
				return fmt.Errorf("failed to decode row in table %s during ALTER TABLE MODIFY: %w", stmt.Table, err)
			}
			if vrow.Version.DeletedAt > 0 { // tombstones keep their old value
				continue
			}
			values := vrow.Data
			if idx >= len(values) {
				continue
			}
			rowNum++
			var copyZeroed []int
			if copies {
				// The copy stores the columns before this one first.
				zeroed, err := copiedZeroDateError(table, values, 0, idx, idx, rowNum)
				if err != nil {
					return err
				}
				copyZeroed = zeroed
			}
			v := values[idx]
			if newCol.generatedExpr != nil {
				// A generated column is computed again from its new
				// expression over the row.
				gv, gerr := evaluateExpression(c, values, newTable.Columns, newCol.generatedExpr, nil)
				if gerr != nil {
					return fmt.Errorf("generated column '%s': %w", newCol.Name, gerr)
				}
				v = gv
			}
			if numbering {
				if n, ok := toFloat64(v); v == nil || (ok && n == 0) {
					autoMax++
					v = autoMax
				} else if ok && int64(n) > autoMax {
					autoMax = int64(n)
				}
			}
			if fromTemporal == "TIME" && v != nil {
				// MODIFY t DATETIME/DATE/TIMESTAMP of a TIME column puts
				// each time on the statement's day, as MySQL does ('10:20:30'
				// failed with 1292).
				switch to := temporalBaseType(newCol.SQLType); to {
				case "DATETIME", "TIMESTAMP", "DATE":
					if at, ok := timeOnStatementDay(v); ok {
						if to == "DATE" {
							v = at.Format("2006-01-02")
						} else {
							v = at.Format("2006-01-02 15:04:05.999999")
						}
					}
				}
			}
			if v != nil && fromTemporal != "TIME" && fromTemporal != "" && temporalBaseType(newCol.SQLType) == "TIME" {
				// MODIFY t TIME of a date column keeps each value's time
				// (a DATE's is midnight), zero dates included, as MySQL
				// converts them; the time is then rounded to the new
				// digits ('23:59:59.99' is 24:00:00).
				if text, ok := toString(v); ok && len(text) >= 10 {
					if _, clock, found := strings.Cut(strings.TrimSpace(text), " "); found {
						v = clock
					} else {
						v = "00:00:00"
					}
				}
			}
			if v != nil && fromTemporal == "" && numberCopiedAsText(&old, &newCol) {
				// MySQL's copy stores a number into a DATE/DATETIME/
				// TIMESTAMP column through its text: INT 121 is '121', no
				// date (1265, 0000-00-00 when lenient; an INSERT reads the
				// number 121 as 2000-01-21), DECIMAL(10,2) 12 '12.00', a
				// FLOAT its six digits.
				v = numberColumnText(&old, v)
			}
			if newCol.Type == "TEXT" || binaryStringColumn(&newCol) {
				if text, ok := scaledNumberText(&old, v); ok {
					// A DECIMAL or FLOAT(M,D) value is its text at the
					// old column's scale, as MySQL copies it
					// (DECIMAL(8,2) 12 is '12.00', too long for
					// VARCHAR(3): 1406).
					v = text
				}
				if newCol.Type == "TEXT" {
					v, _ = convertColumnValue(newCol, v) // a number becomes its text
				}
			} else if members := orderValues(old.SQLType); members != nil && v != nil && (toNumber || hintBaseType(strings.ToUpper(strings.TrimSpace(newCol.SQLType))) == "YEAR") {
				// MODIFY e INT (or YEAR) of an ENUM is each value's
				// position, of a SET its bit mask, as MySQL converts them
				// (the member's text was read as a number; YEAR 'a' is
				// 2001).
				v = enumOrdinal(members, v)
			} else if fromTemporal != "" && (toNumber || hintBaseType(strings.ToUpper(strings.TrimSpace(newCol.SQLType))) == "YEAR") {
				// MODIFY d INT: a date is its number (20240304), a TIME
				// its signed digits, as MySQL converts them; the text was
				// read as a string ('2024-03-04' truncated to 2024, 1265).
				// A YEAR reads that number too: out of range (1264, 0000
				// when lenient) unless it is 0.
				var s string
				switch x := v.(type) {
				case string:
					s = x
				case StringBox:
					s = x.String()
				}
				if n, ok := temporalTextNumber(s, fromTemporal == "TIME"); ok && s != "" {
					v = n
				}
			}
			// The value is converted and checked as a write to the new
			// type would store it (enforceColumnTypes): a narrower VARCHAR,
			// integer, DECIMAL or TEXT type, or a temporal type, fails in
			// strict mode (1406, 1264, 1292, 1366) and stores the nearest
			// value otherwise. Old values used to be kept unchecked and
			// stayed longer or larger than the column allows.
			if hintBaseType(strings.ToUpper(old.SQLType)) != hintBaseType(strings.ToUpper(newCol.SQLType)) {
				// A value converted to a date type that is the zero date
				// is refused under NO_ZERO_DATE, as MySQL's copy stores
				// it (INT 0 to DATE: 1292 "Incorrect date value: '0'").
				if n, ok := toFloat64(v); ok && n == 0 && hintBaseType(strings.ToUpper(old.SQLType)) == "YEAR" {
					v = "0000" // the zero YEAR is its text, as MySQL copies it
				}
				v = markRefusedZeroDate(&newCol, v)
			}
			setWarningRow(rowNum) // MODIFY's warnings name the row, as MySQL's do
			orig := v
			enumZero := false
			if enumValues(newCol.SQLType) != nil && enumValues(old.SQLType) == nil {
				// MySQL copies values into an ENUM as text, so a number 0
				// or the text '0' is the index of the error value '',
				// stored without an error (catalog_enum_zero.go).
				if n, isNum := v.(int64); isNum && n == 0 {
					v = "0"
				}
				if t, isText := toString(v); isText && enumZeroText(t) {
					enumZero = true
				}
			}
			mark := warningMark()
			v, err = ColumnStoredValue(&newCol, v)
			setWarningRow(0)
			if err == nil {
				copyDecimalWarnings(&newCol, orig, mark)
			}
			if err != nil {
				if strings.Contains(err.Error(), "too long") &&
					hintBaseType(strings.ToUpper(old.SQLType)) == hintBaseType(strings.ToUpper(newCol.SQLType)) {
					// A value a shorter type of its own kind cuts is MySQL
					// 8.4's 1265 (VARCHAR(10) to VARCHAR(4)); another type
					// keeps the 1406 an INSERT gets (VARCHAR to CHAR).
					return fmt.Errorf("Data truncated for column '%s' at row %d", newCol.Name, rowNum) //nolint:staticcheck // MySQL's message
				}
				if _, spatial := spatialColumnKind(newCol.SQLType); spatial {
					return err // 1416 and 3643 name no row
				}
				if text, ok := toString(orig); ok && strings.Contains(err.Error(), "invalid decimal value \"") {
					// MySQL's copy converts text to DECIMAL with its own
					// messages: a leading number with junk is 1292, text
					// without one is 1366 naming no column.
					if decimalTextPrefix.MatchString(text) {
						return fmt.Errorf("Truncated incorrect DECIMAL value: '%s'", text) //nolint:staticcheck // MySQL's message (1292)
					}
					return errors.New("Incorrect DECIMAL value: '0' for column '' at row -1") //nolint:staticcheck // MySQL's message (1366)
				}
				if strings.Contains(err.Error(), " at row ") {
					return err // the conversion named it
				}
				return fmt.Errorf("%w at row %d", err, rowNum) // MySQL names the row
			}
			if v == nil && newCol.NotNull {
				// MySQL stores the type's implicit default outside strict
				// mode (NULL becomes 0, ''), and refuses it in strict mode:
				// 1138 "Invalid use of NULL value" when the type stays (or a
				// VARCHAR widens), 1265 for the row when the values are
				// converted to another type (MySQL 8.4).
				if lenient, _ := lenientWrite(); !lenient {
					if sameColumnStorage(old.SQLType, newCol.SQLType) {
						return fmt.Errorf("Invalid use of NULL value") //nolint:staticcheck // MySQL's message (1138)
					}
					return fmt.Errorf("Data truncated for column '%s' at row %d", newCol.Name, rowNum) //nolint:staticcheck // MySQL's message
				}
				v = lenientImplicitDefault(&newCol)
			}
			if newlyUnique && v != nil {
				k := ValueToStringKey(v)
				if seen[k] {
					// MySQL's 1062 names the key the column's UNIQUE becomes
					// (its name, made unique among the table's keys).
					key := c.unusedKeyNameLocked(stmt.Table, newCol.Name)
					return &DuplicateKeyError{Table: stmt.Table, Key: key, Value: k,
						msg: fmt.Sprintf("UNIQUE constraint failed: %s (duplicate value '%s')", key, k)}
				}
				seen[k] = true
			}
			if newCol.Check != nil {
				row := append([]interface{}(nil), values...)
				row[idx] = v
				ok, err := evaluateWhere(c, row, newTable.Columns, newCol.Check, nil)
				if err != nil {
					return fmt.Errorf("column '%s': CHECK: %w", newCol.Name, err)
				}
				if !ok && enumZero && DeclaredCheck(newCol) == "" && v == "" {
					ok = true
				}
				if !ok && !checkIsUnknown(c, row, newTable.Columns, newCol.Check) {
					if DeclaredCheck(newCol) != "" || newCol.CheckStr == "" {
						return fmt.Errorf("column '%s': an existing row violates its CHECK constraint", newCol.Name)
					}
					// The check an UNSIGNED or ENUM type implies: MySQL's
					// 1264/1265 for the row in strict mode, the nearest
					// value (0, '') otherwise.
					if !lenientImpliedCheck(&newTable, row, newCol, false) {
						checkErr := columnCheckError(newCol, false)
						if strings.Contains(checkErr.Error(), " at row ") {
							return checkErr
						}
						return fmt.Errorf("%w at row %d", checkErr, rowNum)
					}
					v = row[idx]
				}
			}
			packed, err := saved.pack(values)
			if err != nil {
				return fmt.Errorf("failed to keep row values during ALTER TABLE MODIFY: %w", err)
			}
			changed := !valuesIdentical(v, values[idx])
			values[idx] = v
			// Generated columns reading the column are computed again over
			// its converted value, as MySQL's table copy does: CONCAT(c,
			// 'x') of a c changed to DECIMAL(4,1) is '2.8x' (it kept '2.75x').
			for _, j := range dependents {
				if j >= len(values) {
					continue
				}
				gcol := &newTable.Columns[j]
				gv, gerr := evaluateExpression(c, values, newTable.Columns, gcol.generatedExpr, nil)
				if gerr != nil {
					return fmt.Errorf("generated column '%s': %w", gcol.Name, gerr)
				}
				setWarningRow(rowNum)
				gv, gerr = ColumnStoredValue(gcol, gv)
				setWarningRow(0)
				if gerr != nil {
					if strings.Contains(gerr.Error(), " at row ") {
						return gerr
					}
					return fmt.Errorf("%w at row %d", gerr, rowNum)
				}
				if gv == nil && gcol.NotNull {
					return fmt.Errorf("Column '%s' cannot be null", gcol.Name) //nolint:staticcheck // MySQL's message (1048)
				}
				if !valuesIdentical(gv, values[j]) {
					values[j] = gv
					changed = true
				}
			}
			if copies {
				zeroed, err := copiedZeroDateError(table, values, idx+1, len(values), idx, rowNum)
				if err != nil {
					return err
				}
				if zeroed = append(copyZeroed, zeroed...); len(zeroed) > 0 {
					zeroDates(values, zeroed) // kept by saved (temporalColumnPositions)
					changed = true
				}
			}
			if !changed {
				continue
			}
			if err := saved.keep(key, packed); err != nil {
				return fmt.Errorf("failed to keep row values during ALTER TABLE MODIFY: %w", err)
			}
			newData, err := encodeVersionedRowFull(values, vrow.Version)
			if err != nil {
				return fmt.Errorf("failed to encode row during ALTER TABLE MODIFY: %w", err)
			}
			keys = append(keys, append([]byte(nil), key...))
			vals = append(vals, newData)
			changedRows++
			if len(keys) == addColumnChunk {
				if err := putRows(tree, keys, vals); err != nil {
					return fmt.Errorf("failed to update row during ALTER TABLE MODIFY: %w", err)
				}
				keys, vals = nil, nil
			}
		}
		if err := putRows(tree, keys, vals); err != nil {
			return fmt.Errorf("failed to update row during ALTER TABLE MODIFY: %w", err)
		}
	}

	// The indexes follow the rewritten rows before the definition is
	// published, still under the shared lock (the table is marked, so no
	// write reaches it, and reads of it wait at its applyGuard); a
	// failure or a redo puts both back (the deferred restore). A change
	// of a primary key column, whose rows may move to new keys
	// (rebuildTableIndexesLocked), rebuilds them after publication under
	// the exclusive lock.
	var defChanges []indexDefChange
	if changedRows > 0 && !positionsInPrimaryKey(table, saved.positions) {
		indexesRebuilt = true
		var err error
		defChanges, err = c.rebuildIndexesSharedLocked(&newTable, false)
		if err != nil {
			return err
		}
	}
	// The rows are written: the definition changes under the exclusive
	// lock (catalog_column_ddl_phase.go).
	if err := p.publish(); err != nil {
		return err
	}
	// MySQL sorts keys again from its stored order (the order this
	// freezes keeps every tie as it is now).
	c.freezeIndexOrderLocked(table)
	if c.isCurrentTxnActive() {
		oldCols := make([]ColumnDef, len(table.Columns))
		copy(oldCols, table.Columns)
		entry := undoEntry{
			action:     undoAlterModifyColumn,
			tableName:  stmt.Table,
			oldColumns: oldCols,
		}
		if stmt.Column.Name != "" {
			entry.oldHistogram = saveColumnHistogram(table, old.Name)
		}
		if changedRows > 0 {
			entry.savedValues = saved
			valuesHandedOff = true
		}
		c.appendUndoEntry(entry)
	}
	// From here the undo entry (or, outside a transaction, the new
	// definition) owns the rewritten rows.
	rowsHandedOff = true

	table.Columns = newColumns
	table.buildColumnIndexCache()
	if numbering && autoMax > atomic.LoadInt64(&table.AutoIncSeq) {
		atomic.StoreInt64(&table.AutoIncSeq, autoMax)
	}
	if changedRows > 0 && !indexesRebuilt {
		if err := c.rebuildTableIndexesLocked(stmt.Table); err != nil {
			return err
		}
	}
	// Indexes whose rebuild changed their definition (a fold change, an
	// older composite index gaining NULL entries) take it now.
	if err := c.applyIndexDefChangesLocked(defChanges); err != nil {
		return err
	}
	// MODIFY/CHANGE discard the statistic only after validation. SET/DROP
	// DEFAULT leave the column name empty and retain the statistic.
	if stmt.Column.Name != "" {
		return c.storeWithoutColumnHistogram(table, old.Name)
	}
	return c.storeTableDef(table)
}

// positionsInPrimaryKey reports whether a column at one of positions is a
// primary key column of table.
func positionsInPrimaryKey(table *TableDef, positions []int) bool {
	for _, i := range positions {
		if i < 0 || i >= len(table.Columns) {
			continue
		}
		if table.Columns[i].PrimaryKey || containsFold(table.PrimaryKey, table.Columns[i].Name) {
			return true
		}
	}
	return false
}

// convertColumnValue converts an existing value to col's type, as a write
// would (enforceColumnTypes); a TEXT column takes a number's text.
func convertColumnValue(col ColumnDef, v interface{}) (interface{}, error) {
	if v == nil {
		return nil, nil
	}
	switch col.Type {
	case "INTEGER":
		return coerceIntegerColumnValue(v)
	case "REAL":
		return coerceRealColumnValue(v)
	case "TEXT":
		if _, isString := v.(string); !isString {
			if _, isBool := v.(bool); !isBool {
				return ValueToStringKey(v), nil
			}
		}
	}
	return v, nil
}

// checkIsUnknown reports whether a CHECK evaluated to NULL, which passes.
func checkIsUnknown(c *Catalog, row []interface{}, columns []ColumnDef, check query.Expression) bool {
	v, err := evaluateExpression(c, row, columns, check, nil)
	return err == nil && v == nil
}

func valuesIdentical(a, b interface{}) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return fmt.Sprintf("%T:%v", a, a) == fmt.Sprintf("%T:%v", b, b)
}

// MoveColumn moves column name of table to the front (first) or after
// column after (MySQL ADD/MODIFY ... FIRST | AFTER col). Rows store values
// by position, so every row is rewritten; SELECT * and INSERT without a
// column list follow the new order. Rolling back restores the old order.
func (c *Catalog) MoveColumn(tableName, name string, first bool, after string) (err error) {
	// Exclusive against DML statements and commits (see schemaSeq); lock
	// order forUpdateMu -> c.mu.
	endDDL := c.beginTableDDL(tableName)
	defer func() { endDDL(err == nil) }()
	// The rows are rewritten: readers see it whole.
	defer c.beginApply([]string{tableName})()
	return c.runColumnDDL(func(p *columnDDLPhase) error { return c.moveColumnPhased(tableName, name, first, after, p) })
}

// moveColumnPhased is MoveColumn's body (runColumnDDL).
func (c *Catalog) moveColumnPhased(tableName, name string, first bool, after string, p *columnDDLPhase) (err error) {
	table, exists := c.tables[tableName]
	if !exists {
		return ErrTableNotFound
	}
	from := -1
	for i, col := range table.Columns {
		if strings.EqualFold(col.Name, name) {
			from = i
		}
	}
	if from < 0 {
		return fmt.Errorf("column %s not found in table %s", name, tableName)
	}
	// order[i] is the old position of the column that ends up at i.
	order := make([]int, 0, len(table.Columns))
	for i := range table.Columns {
		if i != from {
			order = append(order, i)
		}
	}
	to := 0
	if !first {
		to = -1
		for i, old := range order {
			if strings.EqualFold(table.Columns[old].Name, after) {
				to = i + 1
				break
			}
		}
		if to < 0 {
			return fmt.Errorf("column %s not found in table %s", after, tableName)
		}
	}
	order = append(order[:to], append([]int{from}, order[to:]...)...)
	moved := false
	for i, old := range order {
		if i != old {
			moved = true
			break
		}
	}
	if !moved {
		return nil
	}

	newColumns := make([]ColumnDef, len(order))
	for i, old := range order {
		newColumns[i] = table.Columns[old]
	}
	if err := generatedColumnOrderError(newColumns); err != nil {
		return err // MODIFY h ... FIRST before the generated column it reads
	}
	// Every row is rewritten, a chunk at a time while the scan goes on
	// (catalog_alter_row_undo.go); the undo moves the values back.
	if tree, ok := c.rowStoreLocked(table); ok {
		written, err := permuteRowColumns(tree, order, len(table.Columns), -1)
		if err != nil {
			if written > 0 {
				if _, rerr := permuteRowColumns(tree, inverseOrder(order), len(order), written); rerr != nil {
					return fmt.Errorf("table %s: %w; restoring rows failed: %v", tableName, err, rerr)
				}
			}
			return fmt.Errorf("table %s: %w", tableName, err)
		}
		if err := p.publish(); err != nil {
			if _, rerr := permuteRowColumns(tree, inverseOrder(order), len(order), -1); rerr != nil {
				return fmt.Errorf("table %s: %w; restoring rows failed: %v", tableName, err, rerr)
			}
			return err
		}
	}
	// The definition changes under the exclusive lock
	// (catalog_column_ddl_phase.go).
	if err := p.publish(); err != nil {
		return err
	}

	if c.isCurrentTxnActive() {
		oldCols := make([]ColumnDef, len(table.Columns))
		copy(oldCols, table.Columns)
		c.appendUndoEntry(undoEntry{
			action:      undoAlterModifyColumn,
			tableName:   tableName,
			oldColumns:  oldCols,
			columnOrder: inverseOrder(order),
		})
	}
	table.Columns = newColumns
	table.buildColumnIndexCache()
	return c.storeTableDef(table)
}

// sameColumnStorage reports whether MODIFY from type a to type b keeps the
// values as they are (the same type, or a VARCHAR/CHAR made no shorter),
// which MySQL does in place.
func sameColumnStorage(a, b string) bool {
	ua := strings.ToUpper(strings.TrimSpace(a))
	ub := strings.ToUpper(strings.TrimSpace(b))
	if ua == ub {
		return true
	}
	ba, bb := hintBaseType(ua), hintBaseType(ub)
	if ba != bb || (ba != "VARCHAR" && ba != "CHAR") {
		return false
	}
	la, oka := typeLengthArg(ua)
	lb, okb := typeLengthArg(ub)
	return oka && okb && lb >= la
}

// hintBaseType is a type's name before its parentheses.
func hintBaseType(upper string) string {
	if i := strings.IndexAny(upper, "( "); i >= 0 {
		return upper[:i]
	}
	return upper
}

// typeLengthArg reads the first number in a type's parentheses.
func typeLengthArg(upper string) (int, bool) {
	open, end := strings.IndexByte(upper, '('), strings.IndexByte(upper, ')')
	if open < 0 || end <= open {
		return 0, false
	}
	first, _, _ := strings.Cut(upper[open+1:end], ",")
	n, err := strconv.Atoi(strings.TrimSpace(first))
	return n, err == nil
}

// temporalBaseType is DATE, DATETIME, TIMESTAMP or TIME for a column of
// that declared type, else "".
func temporalBaseType(sqlType string) string {
	switch base := hintBaseType(strings.ToUpper(strings.TrimSpace(sqlType))); base {
	case "DATE", "DATETIME", "TIMESTAMP", "TIME":
		return base
	}
	return ""
}

// numberCopiedAsText reports a MODIFY from an integer, DECIMAL or
// floating column to a DATE, DATETIME or TIMESTAMP column.
func numberCopiedAsText(old, newCol *ColumnDef) bool {
	from := hintBaseType(strings.ToUpper(strings.TrimSpace(old.SQLType)))
	if !numericBaseTypes[from] || from == "BIT" {
		return false
	}
	switch temporalBaseType(newCol.SQLType) {
	case "DATE", "DATETIME", "TIMESTAMP":
		return true
	}
	return false
}

// numberColumnText is a number column's value as MySQL reads it as text:
// at a DECIMAL or FLOAT(M,D) column's scale, a FLOAT's six digits, a
// DOUBLE's shortest form.
func numberColumnText(col *ColumnDef, v interface{}) interface{} {
	if text, ok := scaledNumberText(col, v); ok {
		return text
	}
	floating := col.Type == "REAL"
	switch x := v.(type) {
	case float64:
		if declaredLimitsFor(col.SQLType).floatSingle {
			return query.MySQLFloatText(x)
		}
		return query.MySQLDoubleText(x)
	case int64:
		if floating {
			// A whole FLOAT/DOUBLE value reads back as an int64: FLOAT
			// 20240101.5 holds 20240102, which reads '20240100'.
			return numberColumnText(col, float64(x))
		}
		return strconv.FormatInt(x, 10)
	case uint64:
		return strconv.FormatUint(x, 10)
	case query.Decimal:
		return string(x)
	}
	return v
}

// numericBaseTypes are the declared types MySQL converts a temporal value
// to a number for.
var numericBaseTypes = map[string]bool{
	"TINYINT": true, "SMALLINT": true, "MEDIUMINT": true, "INT": true, "INTEGER": true, "BIGINT": true,
	"DECIMAL": true, "DEC": true, "NUMERIC": true, "FIXED": true, "FLOAT": true, "DOUBLE": true, "REAL": true,
	"BIT": true, "BOOL": true, "BOOLEAN": true, "SERIAL": true,
}

// scaledNumberText is a value of a DECIMAL(p,s) or FLOAT/DOUBLE(M,D)
// column written with the column's s or D decimals, as MySQL reads such a
// column as text.
func scaledNumberText(col *ColumnDef, v interface{}) (string, bool) {
	if text, ok := decimalKeyText(col, v); ok {
		return text, true
	}
	l := declaredLimitsFor(col.SQLType)
	if !l.floatFixed || l.floatScale <= 0 {
		return "", false
	}
	var f float64
	switch x := v.(type) {
	case float64:
		f = x
	case int64:
		f = float64(x)
	default:
		return "", false
	}
	if l.floatSingle {
		f = float64(float32(f))
	}
	return strconv.FormatFloat(f, 'f', l.floatScale, 64), true
}

// decimalTextPrefix matches text starting with a number (after spaces).
var decimalTextPrefix = regexp.MustCompile(`^[ \t\n]*[-+]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][-+]?[0-9]+)?`)

// copyDecimalWarnings rewrites the warnings a non-strict MODIFY to DECIMAL
// recorded for a text value as MySQL's copy words them: text without a
// leading number is 1366 naming no column, and a leading number with junk
// passes quietly.
func copyDecimalWarnings(col *ColumnDef, orig interface{}, mark int) {
	text, ok := toString(orig)
	if !ok {
		return
	}
	junk := strings.TrimSpace(text[len(decimalTextPrefix.FindString(text)):]) != ""
	if d := declaredLimitsFor(col.SQLType); d == nil || !d.isDecimal {
		return
	}
	rewriteWarningsSince(mark, func(c Condition) (Condition, bool) {
		msg := strings.ToLower(c.Err.Error())
		switch {
		case strings.Contains(msg, "decimal value"):
			return Condition{Level: "Warning", Err: errors.New("Incorrect DECIMAL value: '0' for column '' at row -1")}, true //nolint:staticcheck // MySQL's message (1366)
		case strings.Contains(msg, "data truncated") && junk:
			return c, false // '12x': a rounded '1.25' keeps its note
		}
		return c, true
	})
}

// unusedKeyNameLocked is the name MySQL gives an unnamed key of table
// starting with column base: base, else base_2, base_3, ... the first no
// key of the table has.
func (c *Catalog) unusedKeyNameLocked(table, base string) string {
	used := map[string]bool{"primary": true}
	for _, idx := range c.indexes {
		if strings.EqualFold(idx.TableName, table) {
			used[strings.ToLower(idx.DisplayName())] = true
		}
	}
	name := base
	for n := 2; used[strings.ToLower(name)]; n++ {
		name = fmt.Sprintf("%s_%d", base, n)
	}
	return name
}
