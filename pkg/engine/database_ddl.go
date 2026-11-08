package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

// executeCreateTable executes CREATE TABLE
func (db *DB) executeCreateTable(ctx context.Context, stmt *query.CreateTableStmt) (Result, error) {
	if stmt.AsSelect != nil {
		return db.executeCreateTableAsSelect(ctx, stmt)
	}
	if stmt.LikeTable != "" {
		return db.executeCreateTableLike(ctx, stmt)
	}
	if stmt.IfNotExists {
		if _, err := db.catalog.GetTable(stmt.Table); err == nil {
			return Result{RowsAffected: 0}, nil
		}
	}
	cleanupOnError := func(primary error) error {
		if cleanupErr := db.catalog.CleanupFailedCreateTable(stmt.Table); cleanupErr != nil {
			return fmt.Errorf("%w; cleanup failed: %v", primary, cleanupErr)
		}
		return primary
	}
	if err := db.catalog.CreateTable(stmt); err != nil {
		return Result{}, err
	}
	// Table keys hold primary-key values as given, so a primary key with a
	// case-insensitive column also gets a hidden unique index of folded
	// keys: 'Bob' and 'bob' were both accepted, and lookups on the key
	// scanned the table (they cannot use the table keys).
	if pk, folds := db.catalog.PrimaryKeyFolds(stmt.Table); folds {
		idx := &query.CreateIndexStmt{Index: stmt.Table + "__pk_ci", Table: stmt.Table, Columns: pk, Unique: true, Hidden: true}
		if err := db.catalog.CreateIndex(idx); err != nil {
			return Result{}, cleanupOnError(fmt.Errorf("creating the primary key's case-insensitive index: %w", err))
		}
	}
	// Named column-level UNIQUE constraints are represented as unique indexes so
	// ALTER TABLE ... DROP CONSTRAINT removes enforcement by dropping the index.
	for _, col := range stmt.Columns {
		if col.UniqueName == "" {
			continue
		}
		idx := &query.CreateIndexStmt{Index: col.UniqueName, Table: stmt.Table, Columns: []string{col.Name}, Unique: true}
		if err := db.catalog.CreateIndex(idx); err != nil {
			return Result{}, cleanupOnError(fmt.Errorf("creating unique constraint %s: %w", col.UniqueName, err))
		}
	}
	// Unnamed column-level UNIQUE: a unique index named after the column.
	if _, err := db.indexUniqueColumns(stmt.Table); err != nil {
		return Result{}, cleanupOnError(err)
	}
	// Table-level UNIQUE (col, ...) constraints are enforced via unique indexes.
	for i, cols := range stmt.UniqueConstraints {
		idxName := fmt.Sprintf("%s_uniq_%d", stmt.Table, i)
		if len(cols) > 0 && query.IsFunctionalKeyPart(cols[0]) {
			idxName = db.tableIndexName(stmt.Table, "", cols) // functional_index
		}
		idx := &query.CreateIndexStmt{Index: idxName, Table: stmt.Table, Columns: cols, Unique: true, IfNotExists: true}
		if err := db.createIndexWithFunctionalParts(idx, db.catalog.CreateIndex); err != nil {
			return Result{}, cleanupOnError(fmt.Errorf("creating unique constraint index: %w", err))
		}
	}
	for _, constraint := range stmt.NamedUniqueConstraints {
		idx := &query.CreateIndexStmt{Index: db.tableIndexName(stmt.Table, constraint.Name, constraint.Columns), Table: stmt.Table, Columns: constraint.Columns, ColumnOptions: constraint.ColumnOptions, Unique: true}
		if err := db.createIndexWithFunctionalParts(idx, db.catalog.CreateIndex); err != nil {
			return Result{}, cleanupOnError(fmt.Errorf("creating unique constraint %s: %w", constraint.Name, err))
		}
	}
	// MySQL in-table KEY/INDEX definitions.
	for _, def := range stmt.Indexes {
		if def.FullText {
			name := db.fullTextIndexName(stmt.Table, def.Name, def.Columns)
			if err := db.catalog.CreateFTSIndex(name, stmt.Table, def.Columns); err != nil {
				return Result{}, cleanupOnError(fmt.Errorf("creating full-text index %s: %w", name, err))
			}
			continue
		}
		idx := &query.CreateIndexStmt{Index: db.tableIndexName(stmt.Table, def.Name, def.Columns), Table: stmt.Table, Columns: def.Columns, ColumnOptions: def.ColumnOptions}
		if err := db.createIndexWithFunctionalParts(idx, db.catalog.CreateIndex); err != nil {
			return Result{}, cleanupOnError(fmt.Errorf("creating index %s: %w", idx.Index, err))
		}
	}
	// Foreign keys no index serves get one, as in InnoDB (after the
	// table's own keys, which may serve them).
	if _, err := db.indexForeignKeys(stmt.Table); err != nil {
		return Result{}, cleanupOnError(err)
	}
	if stmt.AutoIncrementStart > 1 {
		if err := db.catalog.SetAutoIncrementStart(stmt.Table, stmt.AutoIncrementStart); err != nil {
			return Result{}, cleanupOnError(err)
		}
	}
	return Result{RowsAffected: 0}, nil
}

// tableIndexName picks the catalog name of an index defined inside CREATE
// TABLE. Index names are catalog-wide here but per table in MySQL, where
// dumps commonly reuse a name (KEY `user_id`) in several tables: a name
// that is free is kept, otherwise it is prefixed with the table name.
func (db *DB) tableIndexName(table, name string, cols []string) string {
	if name == "" && len(cols) > 0 && query.IsFunctionalKeyPart(cols[0]) {
		name = "functional_index" // MySQL's name for an unnamed one
	}
	if name == "" {
		name = table + "_" + strings.Join(cols, "_") + "_idx"
	}
	if _, err := db.catalog.GetIndex(name); err != nil {
		return name
	}
	if db.catalog.IsImplicitIndexOf(name, table) {
		return name // createUserIndex replaces it
	}
	return table + "_" + name
}

// executeCreateTableLike implements CREATE TABLE name LIKE source as MySQL
// does: the source's columns, keys, checks and indexes, but no rows and no
// foreign keys.
func (db *DB) executeCreateTableLike(ctx context.Context, stmt *query.CreateTableStmt) (Result, error) {
	if _, err := db.catalog.GetTable(stmt.Table); err == nil && stmt.IfNotExists {
		return Result{}, nil
	}
	schema, err := db.TableSchemaWithoutForeignKeys(stmt.LikeTable)
	if err != nil {
		return Result{}, err
	}
	body := schema[strings.IndexByte(schema, '('):]
	parsed, err := query.Parse("CREATE TABLE " + schemaIdentifier(stmt.Table, true) + " " + body)
	if err != nil {
		return Result{}, fmt.Errorf("CREATE TABLE LIKE %s: %w", stmt.LikeTable, err)
	}
	create := parsed.(*query.CreateTableStmt)
	create.Temporary = stmt.Temporary
	if _, err := db.executeCreateTable(ctx, create); err != nil {
		return Result{}, err
	}
	existing := map[string]bool{}
	for _, idx := range db.catalog.GetTableIndexes(stmt.Table) {
		existing[strings.ToLower(strings.Join(idx.Columns, ","))] = true
	}
	for _, idx := range db.catalog.GetTableIndexes(stmt.LikeTable) {
		key := strings.ToLower(strings.Join(idx.Columns, ","))
		if existing[key] {
			continue
		}
		copyIdx := &query.CreateIndexStmt{
			Index:   db.tableIndexName(stmt.Table, idx.Name, idx.Columns),
			Table:   stmt.Table,
			Columns: db.functionalKeyParts(stmt.LikeTable, idx.Columns),
			Unique:  idx.Unique,
		}
		if err := db.createIndexWithFunctionalParts(copyIdx, db.catalog.CreateIndex); err != nil {
			return Result{}, err
		}
		existing[key] = true
	}
	for _, idx := range db.catalog.ListFTSIndexDefs() {
		if !strings.EqualFold(idx.TableName, stmt.LikeTable) {
			continue
		}
		name := db.fullTextIndexName(stmt.Table, idx.Name, idx.Columns)
		if err := db.catalog.CreateFTSIndex(name, stmt.Table, idx.Columns); err != nil {
			return Result{}, err
		}
	}
	return Result{}, nil
}

// fullTextIndexName names a FULLTEXT key of CREATE/ALTER TABLE like
// tableIndexName: MySQL names an unnamed one after its first column, and a
// name another index already uses is prefixed with the table name.
func (db *DB) fullTextIndexName(table, name string, cols []string) string {
	if name == "" && len(cols) > 0 {
		name = cols[0]
	}
	_, ftsErr := db.catalog.GetFTSIndex(name)
	_, idxErr := db.catalog.GetIndex(name)
	if ftsErr != nil && idxErr != nil {
		return name
	}
	return table + "_" + name
}

// fullTextIndexOnTable returns the catalog name of table's full-text index
// called name (see fullTextIndexName), or "".
func (db *DB) fullTextIndexOnTable(table, name string) string {
	for _, candidate := range []string{name, table + "_" + name} {
		if idx, err := db.catalog.GetFTSIndex(candidate); err == nil && strings.EqualFold(idx.TableName, table) {
			return candidate
		}
	}
	return ""
}

// indexNameOnTable resolves MySQL's DROP INDEX name ON table to the catalog
// name: name itself, or the table-prefixed name tableIndexName gave it.
func (db *DB) indexNameOnTable(table, name string) string {
	if idx, err := db.catalog.GetIndex(name); err == nil && strings.EqualFold(idx.TableName, table) {
		return name
	}
	if idx, err := db.catalog.GetIndex(table + "_" + name); err == nil && strings.EqualFold(idx.TableName, table) {
		return table + "_" + name
	}
	return name
}

func (db *DB) executeCreateCollection(ctx context.Context, stmt *query.CreateCollectionStmt) (Result, error) {
	if err := db.catalog.CreateCollection(stmt); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateTableAsSelect implements CREATE TABLE ... AS SELECT (CTAS):
// materialize the query, infer column types, create the table, insert the rows.
func (db *DB) executeCreateTableAsSelect(ctx context.Context, stmt *query.CreateTableStmt) (Result, error) {
	// IF NOT EXISTS on an existing table is a full no-op (matching
	// executeCreateTable's pre-check and MySQL, which warns without even
	// evaluating the source SELECT): without this, CreateTable silently
	// skipped while the insert loop below still appended the CTAS rows into
	// the pre-existing table — silent data duplication.
	if stmt.IfNotExists {
		if _, err := db.catalog.GetTable(stmt.Table); err == nil {
			return Result{RowsAffected: 0}, nil
		}
	}
	rows, err := db.query(ctx, "", stmt.AsSelect, nil)
	if err != nil {
		return Result{}, err
	}
	cols := rows.Columns()
	declTypes := rows.declTypes
	var data [][]interface{}
	for rows.Next() {
		vals := make([]interface{}, len(cols))
		ptrs := make([]interface{}, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			_ = rows.Close()
			return Result{}, err
		}
		data = append(data, vals)
	}
	if err := rows.Close(); err != nil {
		return Result{}, err
	}

	var insertColumns []string
	if len(stmt.Columns) > 0 {
		// As in MySQL, declared columns the query does not return come
		// first, then the query's columns in its order: declared ones with
		// their definition, the others typed from the values as in a
		// plain CTAS. Rows are inserted by column name.
		declared := make(map[string]*query.ColumnDef, len(stmt.Columns))
		for _, c := range stmt.Columns {
			declared[strings.ToLower(c.Name)] = c
		}
		selected := make(map[string]bool, len(cols))
		for _, name := range cols {
			selected[strings.ToLower(name)] = true
		}
		create := *stmt
		create.AsSelect = nil
		create.Columns = nil
		for _, c := range stmt.Columns {
			if !selected[strings.ToLower(c.Name)] {
				create.Columns = append(create.Columns, c)
			}
		}
		for i, name := range cols {
			if c, ok := declared[strings.ToLower(name)]; ok {
				create.Columns = append(create.Columns, c)
			} else {
				create.Columns = append(create.Columns, ctasColumnDef(name, declTypes, data, i))
			}
		}
		if _, err := db.executeCreateTable(ctx, &create); err != nil {
			return Result{}, err
		}
		insertColumns = cols
	} else {
		colDefs := make([]*query.ColumnDef, len(cols))
		for i, name := range cols {
			colDefs[i] = ctasColumnDef(name, declTypes, data, i)
		}
		createStmt := &query.CreateTableStmt{Table: stmt.Table, IfNotExists: stmt.IfNotExists, Temporary: stmt.Temporary, Columns: colDefs}
		if err := db.catalog.CreateTable(createStmt); err != nil {
			return Result{}, err
		}
	}

	inserted := int64(0)
	for _, row := range data {
		valExprs := make([]query.Expression, len(row))
		for j, v := range row {
			valExprs[j] = valueToLiteralExpr(v)
		}
		ins := &query.InsertStmt{Table: stmt.Table, Columns: insertColumns, Values: [][]query.Expression{valExprs}}
		if _, n, err := db.catalog.Insert(ctx, ins, nil); err != nil {
			return Result{}, fmt.Errorf("CTAS insert: %w", err)
		} else {
			inserted += n
		}
	}
	return Result{RowsAffected: inserted}, nil
}

// ctasColumnDef defines CTAS result column i: with the declared type of
// the column it reads (a plain column reference, MIN/MAX of one, SUM/AVG
// of a DECIMAL: VARCHAR(10), DECIMAL(32,2), ENUM(...)), as MySQL does, and
// otherwise with a type inferred from the values (VARCHAR columns became
// TEXT and DECIMAL ones REAL).
func ctasColumnDef(name string, declTypes []string, data [][]interface{}, i int) *query.ColumnDef {
	if i < len(declTypes) && declTypes[i] == jsonExtractDecl {
		declTypes = append([]string(nil), declTypes...)
		declTypes[i] = "JSON"
	}
	if i < len(declTypes) && declTypes[i] != "" && !strings.ContainsRune(declTypes[i], 0) {
		// Parsed under its own name: ENUM and UNSIGNED imply checks that
		// name the column.
		quoted := "`" + strings.ReplaceAll(name, "`", "``") + "`"
		if stmt, err := query.Parse("CREATE TABLE ctas_probe (" + quoted + " " + declTypes[i] + ")"); err == nil {
			if ct, ok := stmt.(*query.CreateTableStmt); ok && len(ct.Columns) == 1 && ct.Columns[0].SQLType != "" &&
				strings.EqualFold(ct.Columns[0].Name, name) {
				return ct.Columns[0]
			}
		}
	}
	return &query.ColumnDef{Name: name, Type: inferCTASColumnType(data, i)}
}

// inferCTASColumnType picks a column type for CTAS from the materialized values.
func inferCTASColumnType(data [][]interface{}, col int) query.TokenType {
	allInt, allNum, sawVal := true, true, false
	for _, row := range data {
		if col >= len(row) || row[col] == nil {
			continue
		}
		sawVal = true
		switch row[col].(type) {
		case int, int64:
		case float64:
			allInt = false
		default:
			allInt = false
			allNum = false
		}
	}
	switch {
	case !sawVal:
		return query.TokenText
	case allInt:
		return query.TokenInteger
	case allNum:
		return query.TokenReal
	default:
		return query.TokenText
	}
}

func (db *DB) executeCreateForeignTable(ctx context.Context, stmt *query.CreateForeignTableStmt) (Result, error) {
	if err := db.catalog.CreateForeignTable(stmt); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeAlterTable executes ALTER TABLE
func (db *DB) executeAlterTable(ctx context.Context, stmt *query.AlterTableStmt) (Result, error) {
	// ALTER TABLE t a, b, ...: the actions in order, stopping at the first
	// failure (the ones before it stay applied, as in MySQL).
	if len(stmt.More) > 0 {
		head := *stmt
		head.More = nil
		for _, action := range append([]*query.AlterTableStmt{&head}, stmt.More...) {
			if _, err := db.executeAlterTable(ctx, action); err != nil {
				return Result{}, err
			}
		}
		return Result{}, nil
	}
	switch stmt.Action {
	case "ADD_INDEX":
		name := stmt.ConstraintName
		if name == "" && len(stmt.ConstraintColumns) > 0 {
			name = stmt.ConstraintColumns[0] // MySQL names it after its first column
			if query.IsFunctionalKeyPart(name) {
				name = "functional_index"
			}
		}
		idx := &query.CreateIndexStmt{
			Index:         db.tableIndexName(stmt.Table, name, stmt.ConstraintColumns),
			Table:         stmt.Table,
			Columns:       stmt.ConstraintColumns,
			ColumnOptions: stmt.ConstraintColumnOptions,
			Unique:        stmt.ConstraintType == "UNIQUE",
		}
		if err := db.createUserIndex(idx); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	case "ADD_FULLTEXT":
		name := db.fullTextIndexName(stmt.Table, stmt.ConstraintName, stmt.ConstraintColumns)
		if err := db.catalog.CreateFTSIndex(name, stmt.Table, stmt.ConstraintColumns); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	case "DROP_INDEX":
		if name := db.fullTextIndexOnTable(stmt.Table, stmt.ConstraintName); name != "" {
			if err := db.catalog.DropFTSIndex(name); err != nil {
				return Result{}, err
			}
			return Result{}, nil
		}
		if err := db.refuseForeignKeyIndexDrop(db.indexNameOnTable(stmt.Table, stmt.ConstraintName)); err != nil {
			return Result{}, err
		}
		if err := db.catalog.DropIndex(db.indexNameOnTable(stmt.Table, stmt.ConstraintName)); err != nil {
			return Result{}, err
		}
		db.dropFunctionalColumns(stmt.Table, db.indexNameOnTable(stmt.Table, stmt.ConstraintName))
		return Result{}, nil
	case "ADD_PRIMARY_KEY":
		return Result{}, db.addPrimaryKey(stmt.Table, stmt.ConstraintColumns)
	case "DROP_PRIMARY_KEY":
		if err := db.catalog.AlterTablePrimaryKey(stmt.Table, nil); err != nil {
			return Result{}, err
		}
		if err := db.catalog.DropIndex(stmt.Table + "__pk_ci"); err != nil && !errors.Is(err, catalog.ErrIndexNotFound) {
			return Result{}, err
		}
		return Result{}, nil
	case "MODIFY", "CHANGE":
		if stmt.Action == "CHANGE" && !strings.EqualFold(stmt.OldName, stmt.Column.Name) {
			rename := &query.AlterTableStmt{Table: stmt.Table, Action: "RENAME_COLUMN", OldName: stmt.OldName, NewName: stmt.Column.Name}
			if err := db.catalog.AlterTableRenameColumn(rename); err != nil {
				return Result{}, err
			}
		}
		modify := *stmt
		modify.Action = "MODIFY"
		addKey, err := db.columnJoinsPrimaryKey(stmt.Table, &stmt.Column)
		if err != nil {
			return Result{}, err
		}
		modify.Column.PrimaryKey = modify.Column.PrimaryKey && !addKey
		if err := db.catalog.AlterTableModifyColumn(&modify); err != nil {
			return Result{}, err
		}
		if _, err := db.indexUniqueColumns(stmt.Table); err != nil {
			return Result{}, err
		}
		if addKey {
			if err := db.addPrimaryKey(stmt.Table, []string{stmt.Column.Name}); err != nil {
				return Result{}, err
			}
		}
		return db.moveAlteredColumn(stmt)
	case "SET_DEFAULT", "DROP_DEFAULT", "SET_VISIBILITY":
		if err := db.catalog.AlterTableModifyColumn(stmt); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	case "AUTO_INCREMENT":
		if err := db.catalog.SetAutoIncrementStart(stmt.Table, stmt.AutoIncrement); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	case "ADD":
		addKey, err := db.columnJoinsPrimaryKey(stmt.Table, &stmt.Column)
		if err != nil {
			return Result{}, err
		}
		if addKey {
			add := *stmt
			add.Column.PrimaryKey = false
			if err := db.catalog.AlterTableAddColumn(&add); err != nil {
				return Result{}, err
			}
			if err := db.addPrimaryKey(stmt.Table, []string{add.Column.Name}); err != nil {
				cleanup := &query.AlterTableStmt{Table: stmt.Table, Action: "DROP", Column: add.Column}
				if cleanupErr := db.catalog.AlterTableDropColumn(cleanup); cleanupErr != nil {
					return Result{}, fmt.Errorf("%w; cleanup failed: %v", err, cleanupErr)
				}
				return Result{}, err
			}
		} else if err := db.catalog.AlterTableAddColumn(stmt); err != nil {
			return Result{}, err
		}
		if stmt.Column.UniqueName != "" {
			idx := &query.CreateIndexStmt{
				Index:   stmt.Column.UniqueName,
				Table:   stmt.Table,
				Columns: []string{stmt.Column.Name},
				Unique:  true,
			}
			if err := db.catalog.CreateIndex(idx); err != nil {
				// Mirror executeCreateTable's cleanupOnError: the column was
				// added, but its UNIQUE constraint index could not be created.
				// Leaving the column behind would report failure while having
				// mutated the schema.
				cleanup := &query.AlterTableStmt{Table: stmt.Table, Action: "DROP", Column: stmt.Column}
				if cleanupErr := db.catalog.AlterTableDropColumn(cleanup); cleanupErr != nil {
					return Result{}, fmt.Errorf("creating unique constraint %s: %w; cleanup failed: %v", stmt.Column.UniqueName, err, cleanupErr)
				}
				return Result{}, fmt.Errorf("creating unique constraint %s: %w", stmt.Column.UniqueName, err)
			}
		}
		if _, err := db.indexForeignKeys(stmt.Table); err != nil {
			return Result{}, err
		}
		if _, err := db.indexUniqueColumns(stmt.Table); err != nil {
			// The column's values collide (a DEFAULT on existing rows):
			// MySQL refuses the ADD the same way.
			cleanup := &query.AlterTableStmt{Table: stmt.Table, Action: "DROP", Column: stmt.Column}
			if cleanupErr := db.catalog.AlterTableDropColumn(cleanup); cleanupErr != nil {
				return Result{}, fmt.Errorf("%w; cleanup failed: %v", err, cleanupErr)
			}
			return Result{}, err
		}
		return db.moveAlteredColumn(stmt)
	case "DROP":
		if err := db.catalog.AlterTableDropColumn(stmt); err != nil {
			return Result{}, err
		}
	case "RENAME_TABLE":
		if err := db.catalog.AlterTableRename(stmt); err != nil {
			return Result{}, err
		}
	case "RENAME_COLUMN":
		if err := db.catalog.AlterTableRenameColumn(stmt); err != nil {
			return Result{}, err
		}
	case "INDEX_VISIBILITY":
		// ALTER INDEX ... VISIBLE/INVISIBLE: accepted for an existing
		// index (MySQL's 1176 otherwise); visibility only steers MySQL's
		// optimizer, and every index stays usable here.
		name := db.indexNameOnTable(stmt.Table, stmt.OldName)
		if idx, err := db.catalog.GetIndex(name); err != nil || !strings.EqualFold(idx.TableName, stmt.Table) || idx.Hidden {
			return Result{}, fmt.Errorf("Key '%s' doesn't exist in table '%s'", stmt.OldName, stmt.Table) //nolint:staticcheck // MySQL's message (1176)
		}
	case "RENAME_INDEX":
		// Index names are catalog-wide: the new name is kept when free and
		// prefixed with the table name otherwise, as for CREATE INDEX.
		if strings.EqualFold(db.indexNameOnTable(stmt.Table, stmt.NewName), db.indexNameOnTable(stmt.Table, stmt.OldName)) {
			if strings.EqualFold(stmt.OldName, stmt.NewName) {
				break
			}
		}
		if idx, err := db.catalog.GetIndex(db.indexNameOnTable(stmt.Table, stmt.NewName)); err == nil && strings.EqualFold(idx.TableName, stmt.Table) {
			return Result{}, fmt.Errorf("Duplicate key name '%s'", stmt.NewName) //nolint:staticcheck // MySQL's message (1061)
		}
		oldName := db.indexNameOnTable(stmt.Table, stmt.OldName)
		if err := db.catalog.RenameIndex(stmt.Table, oldName, db.tableIndexName(stmt.Table, stmt.NewName, nil)); err != nil {
			return Result{}, err
		}
	case "ADD_CONSTRAINT":
		if strings.EqualFold(stmt.ConstraintType, "FOREIGN KEY") {
			if err := db.catalog.AlterTableAddForeignKeyConstraint(ctx, stmt); err != nil {
				return Result{}, err
			}
			if _, err := db.indexForeignKeys(stmt.Table); err != nil {
				return Result{}, err
			}
			break
		}
		if strings.EqualFold(stmt.ConstraintType, "CHECK") {
			if err := db.catalog.AlterTableAddCheckConstraint(stmt); err != nil {
				return Result{}, err
			}
			break
		}
		if !strings.EqualFold(stmt.ConstraintType, "UNIQUE") {
			return Result{}, fmt.Errorf("unsupported ALTER TABLE constraint type: %s", stmt.ConstraintType)
		}
		name := stmt.ConstraintName
		if name == "" && len(stmt.ConstraintColumns) > 0 {
			name = stmt.ConstraintColumns[0] // MySQL names it after its first column
		}
		idx := &query.CreateIndexStmt{
			Index:         db.tableIndexName(stmt.Table, name, stmt.ConstraintColumns),
			Table:         stmt.Table,
			Columns:       stmt.ConstraintColumns,
			ColumnOptions: stmt.ConstraintColumnOptions,
			Unique:        true,
		}
		if err := db.createUserIndex(idx); err != nil {
			return Result{}, err
		}
	case "DROP_CONSTRAINT":
		if err := db.catalog.DropTableConstraint(stmt.Table, stmt.ConstraintName); err != nil {
			if errors.Is(err, catalog.ErrIndexNotFound) {
				// MySQL's 3821 (DROP CHECK) and 3940 (DROP CONSTRAINT).
				if stmt.ConstraintType == "CHECK" {
					return Result{}, fmt.Errorf("Check constraint '%s' is not found in the table.", stmt.ConstraintName) //nolint:staticcheck // MySQL's message
				}
				return Result{}, fmt.Errorf("Constraint '%s' does not exist.", stmt.ConstraintName) //nolint:staticcheck // MySQL's message
			}
			return Result{}, err
		}
	case "ENABLE_RLS":
		if err := db.catalog.EnableRLSTable(stmt.Table); err != nil {
			return Result{}, err
		}
	case "KEYS_HINT":
		if _, err := db.catalog.GetTable(stmt.Table); err != nil {
			return Result{}, err
		}
	default:
		return Result{}, fmt.Errorf("unsupported ALTER TABLE action: %s", stmt.Action)
	}
	return Result{RowsAffected: 0}, nil
}

// moveAlteredColumn applies FIRST / AFTER col of an added or modified column.
func (db *DB) moveAlteredColumn(stmt *query.AlterTableStmt) (Result, error) {
	if !stmt.First && stmt.After == "" {
		return Result{}, nil
	}
	if err := db.catalog.MoveColumn(stmt.Table, stmt.Column.Name, stmt.First, stmt.After); err != nil {
		return Result{}, err
	}
	return Result{}, nil
}

// executeDropTable executes DROP TABLE
func (db *DB) executeDropTable(ctx context.Context, stmt *query.DropTableStmt) (Result, error) {
	if err := db.catalog.DropTable(stmt); err != nil {
		if errors.Is(err, catalog.ErrTableNotFound) {
			// MySQL's error 1051; still errors.Is ErrTableNotFound.
			return Result{}, fmt.Errorf("Unknown table '%s': %w", stmt.Table, err) //nolint:staticcheck // MySQL's message
		}
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

func (db *DB) executeDropCollection(ctx context.Context, stmt *query.DropCollectionStmt) (Result, error) {
	if err := db.catalog.DropCollection(stmt); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateIndex executes CREATE INDEX
func (db *DB) executeCreateIndex(ctx context.Context, stmt *query.CreateIndexStmt) (Result, error) {
	if err := db.createUserIndex(stmt); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateView executes CREATE VIEW
func (db *DB) executeCreateView(ctx context.Context, stmt *query.CreateViewStmt) (Result, error) {
	viewQuery, err := applyCreateViewColumnList(stmt)
	if err != nil {
		return Result{}, err
	}
	if db.viewReadsItself(stmt.Name, viewQuery) {
		// As MySQL does: while it is (re)defined the view does not exist.
		// A cycle of views overflowed the Go stack at the first SELECT.
		return Result{}, fmt.Errorf("table '%s' not found", stmt.Name)
	}
	if stmt.OrReplace {
		var err error
		if stmt.Temporary {
			err = db.catalog.CreateOrReplaceTemporaryViewSQL(stmt.Name, viewQuery, stmt.RawSQL)
		} else {
			err = db.catalog.CreateOrReplaceViewSQL(stmt.Name, viewQuery, stmt.RawSQL)
		}
		if err != nil {
			return Result{}, err
		}
		return Result{RowsAffected: 0}, nil
	}
	if stmt.Temporary {
		err = db.catalog.CreateTemporaryViewSQL(stmt.Name, viewQuery, stmt.RawSQL)
	} else {
		err = db.catalog.CreateViewSQL(stmt.Name, viewQuery, stmt.RawSQL)
	}
	if err != nil {
		if stmt.IfNotExists {
			return Result{RowsAffected: 0}, nil
		}
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

func applyCreateViewColumnList(stmt *query.CreateViewStmt) (*query.SelectStmt, error) {
	if stmt == nil || len(stmt.Columns) == 0 {
		if stmt == nil {
			return nil, fmt.Errorf("nil CREATE VIEW statement")
		}
		return stmt.Query, nil
	}
	if stmt.Query == nil {
		return nil, fmt.Errorf("CREATE VIEW %s has no query", stmt.Name)
	}
	if f := stmt.Query.From; len(stmt.Query.Columns) == 1 && f != nil && f.SubqueryStmt != nil {
		if _, star := stmt.Query.Columns[0].(*query.StarExpr); star {
			// A set operation: the parser named its first branch's columns.
			return stmt.Query, nil
		}
	}
	if len(stmt.Columns) != len(stmt.Query.Columns) {
		return nil, fmt.Errorf("view column list has %d columns but query returns %d columns", len(stmt.Columns), len(stmt.Query.Columns))
	}
	viewQuery := *stmt.Query
	viewQuery.Columns = make([]query.Expression, len(stmt.Query.Columns))
	for i, col := range stmt.Query.Columns {
		if alias, ok := col.(*query.AliasExpr); ok {
			viewQuery.Columns[i] = &query.AliasExpr{Expr: alias.Expr, Alias: stmt.Columns[i]}
			continue
		}
		viewQuery.Columns[i] = &query.AliasExpr{Expr: col, Alias: stmt.Columns[i]}
	}
	return &viewQuery, nil
}

// executeDropView executes DROP VIEW
func (db *DB) executeDropView(ctx context.Context, stmt *query.DropViewStmt) (Result, error) {
	if err := db.catalog.DropView(stmt.Name); err != nil {
		if stmt.IfExists {
			return Result{RowsAffected: 0}, nil
		}
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateTrigger executes CREATE TRIGGER
func (db *DB) executeCreateTrigger(ctx context.Context, stmt *query.CreateTriggerStmt) (Result, error) {
	if err := db.catalog.CreateTriggerSQL(stmt, stmt.RawSQL); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeDropTrigger executes DROP TRIGGER
func (db *DB) executeDropTrigger(ctx context.Context, stmt *query.DropTriggerStmt) (Result, error) {
	if err := db.catalog.DropTrigger(stmt.Name); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateProcedure executes CREATE PROCEDURE
func (db *DB) executeCreateProcedure(ctx context.Context, stmt *query.CreateProcedureStmt) (Result, error) {
	if err := db.catalog.CreateProcedureSQL(stmt, stmt.RawSQL); err != nil {
		if stmt.IfNotExists {
			return Result{}, nil // Silently succeed
		}
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeDropProcedure executes DROP PROCEDURE
func (db *DB) executeDropProcedure(ctx context.Context, stmt *query.DropProcedureStmt) (Result, error) {
	if err := db.catalog.DropProcedure(catalog.RoutineKey(stmt.Name, stmt.IsFunction)); err != nil {
		if stmt.IfExists {
			return Result{}, nil // Silently succeed
		}
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreatePolicy executes CREATE POLICY for row-level security
func (db *DB) executeCreatePolicy(ctx context.Context, stmt *query.CreatePolicyStmt) (Result, error) {
	// Check if RLS is enabled
	if !db.catalog.IsRLSEnabled() {
		return Result{}, errors.New("row-level security is not enabled for this database")
	}
	if _, err := db.catalog.GetTable(stmt.Table); err != nil {
		return Result{}, err
	}

	// Convert Event string to PolicyType
	var policyType security.PolicyType
	switch toUpperFast(stmt.Event) {
	case "ALL":
		policyType = security.PolicyAll
	case "SELECT":
		policyType = security.PolicySelect
	case "INSERT":
		policyType = security.PolicyInsert
	case "UPDATE":
		policyType = security.PolicyUpdate
	case "DELETE":
		policyType = security.PolicyDelete
	default:
		return Result{}, fmt.Errorf("invalid policy event: %s", stmt.Event)
	}

	// Convert Expression to string for storage
	usingExpr := ""
	if stmt.Using != nil {
		usingExpr = expressionToString(stmt.Using)
		// A partially rendered expression is as unsafe as an empty one: the
		// stored string is re-parsed at query time, so a truncated render
		// enforces different semantics than the authored policy.
		if usingExpr == "" || !expressionRenderable(stmt.Using) {
			// Fail closed: an expression was given but cannot be rendered.
			// Silently storing "TRUE" would weaken a restrictive policy into
			// allow-all.
			return Result{}, fmt.Errorf("unsupported expression in USING clause: policy would be silently permissive")
		}
	}
	checkExpr := ""
	if stmt.WithCheck != nil {
		checkExpr = expressionToString(stmt.WithCheck)
		if checkExpr == "" || !expressionRenderable(stmt.WithCheck) {
			return Result{}, fmt.Errorf("unsupported expression in WITH CHECK clause: policy would be silently permissive")
		}
	}
	if usingExpr == "" {
		usingExpr = "TRUE" // Default to allowing all if no expression
	}

	// Create the policy
	policy := &security.Policy{
		Name:            stmt.Name,
		TableName:       stmt.Table,
		Type:            policyType,
		Expression:      usingExpr,
		CheckExpression: checkExpr,
		Restrictive:     !stmt.Permissive,
		Users:           nil, // Could be extracted from ForRoles
		Roles:           stmt.ForRoles,
		Enabled:         true,
	}

	if err := db.catalog.CreateRLSPolicy(policy); err != nil {
		return Result{}, err
	}

	return Result{RowsAffected: 0}, nil
}

// expressionToString converts an expression to its SQL string representation
func expressionToString(expr query.Expression) string {
	if expr == nil {
		return ""
	}

	switch e := expr.(type) {
	case *query.Identifier:
		return e.Name
	case *query.QualifiedIdentifier:
		if e.Table != "" {
			var sb strings.Builder
			sb.Grow(len(e.Table) + 1 + len(e.Column))
			sb.WriteString(e.Table)
			sb.WriteByte('.')
			sb.WriteString(e.Column)
			return sb.String()
		}
		return e.Column
	case *query.StringLiteral:
		// SQL-standard quote doubling: the rendered expression is re-parsed
		// by the RLS evaluator (security/rls.go parses policy.Expression), so
		// an embedded quote must render as '' — a bare quote would terminate
		// the literal early and mis-structure the re-parsed policy.
		var sb strings.Builder
		sb.Grow(len(e.Value) + 2)
		sb.WriteByte('\'')
		for i := 0; i < len(e.Value); i++ {
			if e.Value[i] == '\'' {
				sb.WriteByte('\'')
			}
			sb.WriteByte(e.Value[i])
		}
		sb.WriteByte('\'')
		return sb.String()
	case *query.NumberLiteral:
		return e.Raw
	case *query.BooleanLiteral:
		if e.Value {
			return "TRUE"
		}
		return "FALSE"
	case *query.NullLiteral:
		return "NULL"
	case *query.BinaryExpr:
		left := expressionToString(e.Left)
		right := expressionToString(e.Right)
		op := tokenTypeToString(e.Operator)
		var sb strings.Builder
		sb.Grow(len(left) + 1 + len(op) + 1 + len(right))
		sb.WriteString(left)
		sb.WriteByte(' ')
		sb.WriteString(op)
		sb.WriteByte(' ')
		sb.WriteString(right)
		return sb.String()
	case *query.UnaryExpr:
		op := tokenTypeToString(e.Operator)
		operand := expressionToString(e.Expr)
		var sb strings.Builder
		sb.Grow(len(op) + 1 + len(operand))
		sb.WriteString(op)
		sb.WriteByte(' ')
		sb.WriteString(operand)
		return sb.String()
	case *query.FunctionCall:
		args := make([]string, len(e.Args))
		for i, arg := range e.Args {
			args[i] = expressionToString(arg)
		}
		joined := strings.Join(args, ", ")
		var sb strings.Builder
		sb.Grow(len(e.Name) + 1 + len(joined) + 1)
		sb.WriteString(e.Name)
		sb.WriteByte('(')
		sb.WriteString(joined)
		sb.WriteByte(')')
		return sb.String()
	case *query.InExpr:
		exprStr := expressionToString(e.Expr)
		items := make([]string, len(e.List))
		for i, item := range e.List {
			items[i] = expressionToString(item)
		}
		joined := strings.Join(items, ", ")
		var sb strings.Builder
		sb.Grow(len(exprStr) + 10 + len(joined) + 1)
		sb.WriteString(exprStr)
		if e.Not {
			// The rendered string is re-parsed by the RLS evaluator
			// (security/rls.go parses policy.Expression), so dropping NOT
			// silently inverted the policy: the rows it was written to hide
			// became the only visible ones, and vice versa.
			sb.WriteString(" NOT")
		}
		sb.WriteString(" IN (")
		sb.WriteString(joined)
		sb.WriteByte(')')
		return sb.String()
	case *query.LikeExpr:
		exprStr := expressionToString(e.Expr)
		patternStr := expressionToString(e.Pattern)
		var sb strings.Builder
		if e.Not {
			sb.Grow(len(exprStr) + 10 + len(patternStr))
			sb.WriteString(exprStr)
			sb.WriteString(" NOT LIKE ")
		} else {
			sb.Grow(len(exprStr) + 6 + len(patternStr))
			sb.WriteString(exprStr)
			sb.WriteString(" LIKE ")
		}
		sb.WriteString(patternStr)
		if e.Escape != nil {
			// The rendered string is re-parsed by the RLS evaluator
			// (security/rls.go parses policy.Expression), so dropping ESCAPE
			// would silently change the policy's matching semantics.
			sb.WriteString(" ESCAPE ")
			sb.WriteString(expressionToString(e.Escape))
		}
		return sb.String()
	case *query.IsNullExpr:
		exprStr := expressionToString(e.Expr)
		var sb strings.Builder
		if e.Not {
			sb.Grow(len(exprStr) + 12)
			sb.WriteString(exprStr)
			sb.WriteString(" IS NOT NULL")
		} else {
			sb.Grow(len(exprStr) + 8)
			sb.WriteString(exprStr)
			sb.WriteString(" IS NULL")
		}
		return sb.String()
	case *query.BetweenExpr:
		exprStr := expressionToString(e.Expr)
		lowerStr := expressionToString(e.Lower)
		upperStr := expressionToString(e.Upper)
		keyword := " BETWEEN "
		if e.Not {
			keyword = " NOT BETWEEN "
		}
		var sb strings.Builder
		sb.Grow(len(exprStr) + len(keyword) + len(lowerStr) + 5 + len(upperStr))
		sb.WriteString(exprStr)
		sb.WriteString(keyword)
		sb.WriteString(lowerStr)
		sb.WriteString(" AND ")
		sb.WriteString(upperStr)
		return sb.String()
	default:
		return ""
	}
}

// expressionRenderable reports whether expressionToString can render every node
// of expr — the exact inverse of its case coverage. It exists because
// executeCreatePolicy renders a policy's USING/WITH CHECK clause to a string
// that the RLS evaluator re-parses at QUERY time (security/rls.go parses
// policy.Expression), so a partially rendered expression must fail closed.
//
// expressionToString on its own cannot report that: an unhandled node renders
// as "" but only makes the WHOLE string empty when it is the root, so
// `active = (SELECT 1)` rendered as "active = " and satisfied the whole-string
// emptiness check — storing a mangled policy that denied every row it was
// authored to grant, silently, with no error at DDL or query time.
//
// Drift between this predicate and expressionToString must fail SAFE (treating
// a renderable expression as unrenderable), never the reverse: the default case
// below returns false, so a newly added expressionToString case that is not
// mirrored here over-rejects rather than silently storing a truncated policy.
func expressionRenderable(expr query.Expression) bool {
	switch e := expr.(type) {
	case nil:
		return true
	case *query.Identifier, *query.QualifiedIdentifier, *query.StringLiteral,
		*query.NumberLiteral, *query.BooleanLiteral, *query.NullLiteral:
		return true
	case *query.BinaryExpr:
		// An unmapped operator token would render as "" between its operands.
		if tokenTypeToString(e.Operator) == "" {
			return false
		}
		return expressionRenderable(e.Left) && expressionRenderable(e.Right)
	case *query.UnaryExpr:
		if tokenTypeToString(e.Operator) == "" {
			return false
		}
		return expressionRenderable(e.Expr)
	case *query.FunctionCall:
		for _, arg := range e.Args {
			if !expressionRenderable(arg) {
				return false
			}
		}
		return true
	case *query.InExpr:
		// A subquery operand is dropped entirely by the renderer, silently
		// turning "IN (subquery)" into "IN (empty list)".
		if e.Subquery != nil {
			return false
		}
		if !expressionRenderable(e.Expr) {
			return false
		}
		for _, item := range e.List {
			if !expressionRenderable(item) {
				return false
			}
		}
		return true
	case *query.LikeExpr:
		if !expressionRenderable(e.Expr) || !expressionRenderable(e.Pattern) {
			return false
		}
		if e.Escape != nil {
			return expressionRenderable(e.Escape)
		}
		return true
	case *query.IsNullExpr:
		return expressionRenderable(e.Expr)
	case *query.BetweenExpr:
		return expressionRenderable(e.Expr) &&
			expressionRenderable(e.Lower) &&
			expressionRenderable(e.Upper)
	default:
		return false
	}
}

// tokenTypeToString converts a token type to its string representation
func tokenTypeToString(tok query.TokenType) string {
	switch tok {
	case query.TokenEq:
		return "="
	case query.TokenNeq:
		return "!="
	case query.TokenLt:
		return "<"
	case query.TokenGt:
		return ">"
	case query.TokenLte:
		return "<="
	case query.TokenGte:
		return ">="
	case query.TokenAnd:
		return "AND"
	case query.TokenOr:
		return "OR"
	case query.TokenNot:
		return "NOT"
	case query.TokenPlus:
		return "+"
	case query.TokenMinus:
		return "-"
	case query.TokenStar:
		return "*"
	case query.TokenSlash:
		return "/"
	default:
		return ""
	}
}

// executeDropPolicy executes DROP POLICY
func (db *DB) executeDropPolicy(ctx context.Context, stmt *query.DropPolicyStmt) (Result, error) {
	// Check if RLS is enabled
	if !db.catalog.IsRLSEnabled() {
		return Result{}, errors.New("row-level security is not enabled for this database")
	}

	tableName := stmt.Table
	if tableName == "" {
		return Result{}, errors.New("table name required for DROP POLICY")
	}

	if err := db.catalog.DropRLSPolicy(tableName, stmt.Name); err != nil {
		if stmt.IfExists && err.Error() == "security policy not found" {
			return Result{RowsAffected: 0}, nil
		}
		return Result{}, err
	}

	return Result{RowsAffected: 0}, nil
}

// executeVacuum executes VACUUM
func (db *DB) executeVacuum(ctx context.Context, stmt *query.VacuumStmt) (Result, error) {
	if err := db.catalog.Vacuum(db.options.Maintenance.AutoVacuumRetention); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeAnalyze executes ANALYZE
func (db *DB) executeAnalyze(ctx context.Context, stmt *query.AnalyzeStmt) (Result, error) {
	if stmt.Table == "" {
		tables := db.catalog.ListTables()
		for _, tableName := range tables {
			if err := db.catalog.Analyze(tableName); err != nil {
				return Result{}, err
			}
		}
	} else {
		if err := db.catalog.Analyze(stmt.Table); err != nil {
			return Result{}, err
		}
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateMaterializedView executes CREATE MATERIALIZED VIEW
func (db *DB) executeCreateMaterializedView(ctx context.Context, stmt *query.CreateMaterializedViewStmt) (Result, error) {
	if err := db.catalog.CreateMaterializedViewSQL(stmt.Name, stmt.Query, stmt.IfNotExists, stmt.RawSQL); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeDropMaterializedView executes DROP MATERIALIZED VIEW
func (db *DB) executeDropMaterializedView(ctx context.Context, stmt *query.DropMaterializedViewStmt) (Result, error) {
	if err := db.catalog.DropMaterializedView(stmt.Name, stmt.IfExists); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeRefreshMaterializedView executes REFRESH MATERIALIZED VIEW
func (db *DB) executeRefreshMaterializedView(ctx context.Context, stmt *query.RefreshMaterializedViewStmt) (Result, error) {
	if err := db.catalog.RefreshMaterializedView(stmt.Name); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateFTSIndex executes CREATE FULLTEXT INDEX
func (db *DB) executeCreateFTSIndex(ctx context.Context, stmt *query.CreateFTSIndexStmt) (Result, error) {
	if err := db.catalog.CreateFTSIndex(stmt.Index, stmt.Table, stmt.Columns); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateVectorIndex executes CREATE VECTOR INDEX
func (db *DB) executeCreateVectorIndex(ctx context.Context, stmt *query.CreateVectorIndexStmt) (Result, error) {
	if err := db.catalog.CreateVectorIndex(stmt.Index, stmt.Table, stmt.Column); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// addPrimaryKey gives a table a primary key (ALTER TABLE ADD PRIMARY KEY,
// or a column added or modified with PRIMARY KEY); the key it already has
// is accepted again.
func (db *DB) addPrimaryKey(tableName string, columns []string) error {
	table, err := db.catalog.GetTable(tableName)
	if err != nil {
		return err
	}
	same := len(table.PrimaryKey) == len(columns)
	for i := 0; same && i < len(table.PrimaryKey); i++ {
		same = strings.EqualFold(table.PrimaryKey[i], columns[i])
	}
	if same {
		return nil
	}
	if err := db.catalog.AlterTablePrimaryKey(tableName, columns); err != nil {
		return err
	}
	// A case-insensitive key is enforced by a hidden folded index, as in
	// CREATE TABLE.
	if pk, folds := db.catalog.PrimaryKeyFolds(tableName); folds {
		idx := &query.CreateIndexStmt{Index: tableName + "__pk_ci", Table: tableName, Columns: pk, Unique: true, Hidden: true}
		if err := db.catalog.CreateIndex(idx); err != nil {
			err = fmt.Errorf("duplicate entry for key 'PRIMARY': %w", err)
			if rbErr := db.catalog.AlterTablePrimaryKey(tableName, nil); rbErr != nil {
				err = fmt.Errorf("%w; restoring the table failed: %v", err, rbErr)
			}
			return err
		}
	}
	return nil
}

// columnJoinsPrimaryKey reports whether an added or modified column
// declared PRIMARY KEY becomes the table's key; a table that has another
// key refuses it, as MySQL does.
func (db *DB) columnJoinsPrimaryKey(tableName string, col *query.ColumnDef) (bool, error) {
	if col == nil || !col.PrimaryKey {
		return false, nil
	}
	table, err := db.catalog.GetTable(tableName)
	if err != nil {
		return false, err
	}
	if len(table.PrimaryKey) == 0 {
		return true, nil
	}
	if len(table.PrimaryKey) == 1 && strings.EqualFold(table.PrimaryKey[0], col.Name) {
		return false, nil
	}
	return false, fmt.Errorf("multiple primary key defined")
}

// viewReadsItself reports whether a view definition reads the view name,
// directly or through other views.
func (db *DB) viewReadsItself(name string, q *query.SelectStmt) bool {
	seen := map[string]bool{}
	var reads func(stmt query.Statement, depth int) bool
	reads = func(stmt query.Statement, depth int) bool {
		if depth > 256 {
			return true
		}
		for _, t := range query.TablesReadBy(stmt) {
			lower := strings.ToLower(t)
			if strings.EqualFold(t, name) {
				return true
			}
			if seen[lower] {
				continue
			}
			seen[lower] = true
			if v, err := db.catalog.GetView(t); err == nil && v != nil && reads(v, depth+1) {
				return true
			}
		}
		return false
	}
	return reads(q, 0)
}
