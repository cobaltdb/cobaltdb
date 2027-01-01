package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

// executeCreateTable executes CREATE TABLE
func (db *DB) executeCreateTable(ctx context.Context, stmt *query.CreateTableStmt) (Result, error) {
	if err := checkStorageEngine(ctx, stmt.Engine, stmt.Table, true); err != nil {
		return Result{}, err
	}
	if stmt.AsSelect != nil {
		return db.executeCreateTableAsSelect(ctx, stmt)
	}
	if stmt.LikeTable != "" {
		return db.executeCreateTableLike(ctx, stmt)
	}
	if stmt.IfNotExists {
		if _, err := db.catalog.GetTable(stmt.Table); err == nil {
			catalog.NoteNote(&tableExistsError{name: stmt.Table}) // MySQL's note 1050
			return Result{RowsAffected: 0}, nil
		}
	}
	if stmt.MultiplePrimaryKey {
		// The keys come before the AUTO_INCREMENT check (1068, not 1075).
		if err := createTableKeyError(stmt); err != nil {
			return Result{}, err
		}
	}
	if stmt.Temporary && stmt.Partition != nil {
		return Result{}, errTemporaryPartitions
	}
	if err := createTableAutoKeyError(stmt); err != nil {
		return Result{}, err
	}
	if err := createTableKeyError(stmt); err != nil {
		return Result{}, err
	}
	if err := createTableNullKeyError(stmt); err != nil {
		return Result{}, err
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
		idx := &query.CreateIndexStmt{Index: db.newPrimaryKeyFoldIndexName(stmt.Table), Table: stmt.Table, Columns: pk, Unique: true, Hidden: true}
		if err := db.catalog.CreateIndex(idx); err != nil {
			return Result{}, cleanupOnError(fmt.Errorf("creating the primary key's case-insensitive index: %w", err))
		}
	}
	// The table's keys, created in definition order and named as MySQL
	// names them (createTableKeyNames), so their order (IndexDef.Seq) and
	// names match MySQL's. Column-level and table-level UNIQUE constraints
	// are unique indexes, so DROP INDEX / DROP CONSTRAINT removes them.
	keyNames, keyOrder, _, _ := createTableKeyNames(stmt) // dup refused before the table was made
	pendingUnique := map[string]bool{}
	for _, col := range db.catalog.UniqueColumnsWithoutIndex(stmt.Table) {
		pendingUnique[strings.ToLower(col)] = true
	}
	for _, ref := range keyOrder {
		kind, arg, _ := strings.Cut(ref, ":")
		var (
			cols, options []string
			unique        = true
			fullText      bool
			spatial       bool
			comment       string
			invisible     bool
			parser        string
		)
		switch kind {
		case "c":
			col := stmt.Columns[0]
			for _, c := range stmt.Columns {
				if strings.EqualFold(c.Name, arg) {
					col = c
				}
			}
			if col.UniqueName == "" {
				if !pendingUnique[arg] {
					continue // a primary key column: no index of its own
				}
				if _, err := db.indexUniqueColumnNamed(stmt.Table, col.Name, keyNames[ref]); err != nil {
					return Result{}, cleanupOnError(err)
				}
				continue
			}
			cols = []string{col.Name}
		case "u":
			i, _ := strconv.Atoi(arg)
			cols = stmt.UniqueConstraints[i]
		case "n":
			i, _ := strconv.Atoi(arg)
			cols, options = stmt.NamedUniqueConstraints[i].Columns, stmt.NamedUniqueConstraints[i].ColumnOptions
			comment = stmt.NamedUniqueConstraints[i].Comment
			invisible = stmt.NamedUniqueConstraints[i].Invisible
		case "k":
			i, _ := strconv.Atoi(arg)
			def := stmt.Indexes[i]
			cols, options, unique, fullText, comment = def.Columns, def.ColumnOptions, false, def.FullText, def.Comment
			spatial, invisible, parser = def.Spatial, def.Invisible, def.Parser
		default:
			continue
		}
		if fullText {
			if err := db.createKeyedFullTextIndex(stmt.Table, keyNames[ref], cols, parser, comment); err != nil {
				if kd := (*catalog.KeyDefinitionError)(nil); errors.Is(err, catalog.ErrFullTextPartitioned) || errors.As(err, &kd) {
					return Result{}, cleanupOnError(err) // MySQL's 1214, 1283 or 3152 text
				}
				return Result{}, cleanupOnError(fmt.Errorf("creating full-text index %s: %w", keyNames[ref], err))
			}
			db.catalog.NoteDuplicateFullTextIndex(stmt.Table, keyNames[ref]) // MySQL's 1831
			continue
		}
		name, key, err := db.newIndex(stmt.Table, keyNames[ref], cols)
		if err != nil {
			return Result{}, cleanupOnError(err)
		}
		idx := &query.CreateIndexStmt{Index: name, KeyName: key, Table: stmt.Table, Columns: cols, ColumnOptions: options, Unique: unique, Comment: comment, Spatial: spatial, Invisible: invisible}
		if err := db.createIndexWithFunctionalParts(idx, db.catalog.CreateIndex); err != nil {
			if spatial {
				return Result{}, cleanupOnError(err) // MySQL's 1252/1687 texts
			}
			if kd := (*catalog.KeyDefinitionError)(nil); errors.As(err, &kd) {
				return Result{}, cleanupOnError(kd)
			}
			return Result{}, cleanupOnError(fmt.Errorf("creating index %s: %w", key, err))
		}
		db.catalog.NoteDuplicateIndex(stmt.Table, name) // MySQL's 1831
	}
	// Column-level UNIQUE columns not met above.
	if _, err := db.indexUniqueColumns(stmt.Table); err != nil {
		return Result{}, cleanupOnError(err)
	}
	// Foreign keys no index serves get one, as in InnoDB (after the
	// table's own keys, which may serve them).
	if err := foreignKeyIndexNameClash(stmt, keyNames, db.catalog.ForeignKeysWithoutIndex(stmt.Table)); err != nil {
		return Result{}, cleanupOnError(err)
	}
	if _, err := db.indexForeignKeys(stmt.Table); err != nil {
		return Result{}, cleanupOnError(err)
	}
	db.orderCreateTableKeys(stmt, keyNames)
	db.catalog.MarkNullPartKeys(stmt.Table, keysBeforePrimaryKey(stmt, keyNames))
	if stmt.AutoIncrementStart > 1 {
		if err := db.catalog.SetAutoIncrementStart(stmt.Table, stmt.AutoIncrementStart); err != nil {
			return Result{}, cleanupOnError(err)
		}
	}
	// MySQL's limits: 1017 columns, 64 keys, 16 key parts, comments.
	if err := db.catalog.TableDefinitionLimitError(stmt.Table); err != nil {
		return Result{}, cleanupOnError(err)
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateTableLike implements CREATE TABLE name LIKE source as MySQL
// does: the source's columns, keys, checks and indexes, but no rows and no
// foreign keys.
func (db *DB) executeCreateTableLike(ctx context.Context, stmt *query.CreateTableStmt) (Result, error) {
	if _, err := db.catalog.GetTable(stmt.Table); err == nil && stmt.IfNotExists {
		catalog.NoteNote(&tableExistsError{name: stmt.Table})
		return Result{}, nil
	}
	schema, err := db.TableSchemaWithoutForeignKeys(stmt.LikeTable)
	if err != nil {
		return Result{}, err
	}
	body := schema[strings.IndexByte(schema, '('):]
	// MySQL copies the partitioning too; the engine schema text has none.
	if src, err := db.catalog.GetTable(stmt.LikeTable); err == nil && src.Partition != nil {
		if text, err := db.catalog.MySQLCreateTable(stmt.LikeTable); err == nil {
			if loc := partitionClauseStart.FindStringIndex(text); loc != nil {
				body = strings.TrimSuffix(strings.TrimSpace(body), ";") + " " + query.StripExecutableComments(text[loc[0]+1:])
			}
		}
	}
	parsed, err := query.Parse("CREATE TABLE " + schemaIdentifier(stmt.Table, true) + " " + body)
	if err != nil {
		return Result{}, fmt.Errorf("CREATE TABLE LIKE %s: %w", stmt.LikeTable, err)
	}
	create := parsed.(*query.CreateTableStmt)
	create.Temporary = stmt.Temporary
	renumberCopiedChecks(create, stmt.LikeTable)
	if createTableAutoKeyError(create) != nil {
		db.carryAutoIncrementKey(create, stmt.LikeTable)
	}
	// The schema text names every text column's collation; a column that
	// only inherited the table's keeps inheriting it, or SHOW CREATE TABLE
	// of the copy printed CHARACTER SET/COLLATE MySQL leaves out.
	if src, err := db.catalog.GetTable(stmt.LikeTable); err == nil {
		// MySQL copies the table options: the COMMENT was lost.
		if create.Comment == "" {
			create.Comment = src.Comment
		}
		if create.RowFormat == "" {
			create.RowFormat = src.RowFormat
		}
		if create.Options == nil && len(src.Options) > 0 {
			create.Options = make(map[string]string, len(src.Options))
			for k, v := range src.Options {
				create.Options[k] = v
			}
		}
		inherited := map[string]bool{}
		for _, col := range src.Columns {
			if !col.ExplicitCollation {
				inherited[strings.ToLower(col.Name)] = true
			}
		}
		for _, col := range create.Columns {
			if col != nil && inherited[strings.ToLower(col.Name)] && strings.EqualFold(col.Collation, src.Collation) {
				col.Collation = ""
			}
		}
	}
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
		name, keyName, err := db.newIndex(stmt.Table, idx.DisplayName(), idx.Columns)
		if err != nil {
			return Result{}, err
		}
		copyIdx := &query.CreateIndexStmt{
			Index:     name,
			KeyName:   keyName,
			Comment:   idx.Comment,
			Table:     stmt.Table,
			Columns:   db.functionalKeyParts(stmt.LikeTable, idx.Columns),
			Unique:    idx.Unique,
			Invisible: idx.Invisible,
			Spatial:   idx.Spatial,
			// Key part options ((10), DESC) are copied, as in MySQL.
			ColumnOptions: append([]string(nil), idx.ColumnOptions...),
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
		if err := db.createKeyedFullTextIndex(stmt.Table, idx.DisplayName(), idx.Columns, idx.Parser, idx.Comment); err != nil {
			return Result{}, err
		}
	}
	return Result{}, nil
}

// errTemporaryPartitions is MySQL's 1562: a temporary table cannot be
// partitioned.
var errTemporaryPartitions = errors.New("Cannot create temporary table with partitions") //nolint:staticcheck // MySQL's message (1562)

// partitionClauseStart finds SHOW CREATE TABLE's partition clause
// (/*!50100 PARTITION BY ..., /*!50500 for COLUMNS).
var partitionClauseStart = regexp.MustCompile(`\n/\*!5\d{4} PARTITION BY`)

// carryAutoIncrementKey adds to a CREATE TABLE LIKE's statement the
// source's secondary key that leads with its AUTO_INCREMENT column. The
// schema text holds no secondary keys (they are copied after the table
// is created), so a copy of `c INT AUTO_INCREMENT, PRIMARY KEY (id),
// KEY (c)` failed the AUTO_INCREMENT key check (1075).
func (db *DB) carryAutoIncrementKey(create *query.CreateTableStmt, source string) {
	var auto string
	for _, col := range create.Columns {
		if col != nil && col.AutoIncrement {
			auto = col.Name
		}
	}
	if auto == "" {
		return
	}
	for _, idx := range db.catalog.GetTableIndexes(source) {
		if len(idx.Columns) == 0 || !strings.EqualFold(idx.Columns[0], auto) || query.IsFunctionalKeyPart(idx.Columns[0]) {
			continue
		}
		cols := append([]string(nil), idx.Columns...)
		opts := append([]string(nil), idx.ColumnOptions...)
		if idx.Unique {
			create.NamedUniqueConstraints = append(create.NamedUniqueConstraints, query.UniqueConstraintDef{
				Name: idx.DisplayName(), Columns: cols, ColumnOptions: opts, Comment: idx.Comment, Invisible: idx.Invisible})
			create.KeyOrder = append(create.KeyOrder, "n:"+strconv.Itoa(len(create.NamedUniqueConstraints)-1))
		} else {
			create.Indexes = append(create.Indexes, query.TableIndexDef{
				Name: idx.DisplayName(), Columns: cols, ColumnOptions: opts, Comment: idx.Comment, Invisible: idx.Invisible, Spatial: idx.Spatial})
			create.KeyOrder = append(create.KeyOrder, "k:"+strconv.Itoa(len(create.Indexes)-1))
		}
		return
	}
}

func (db *DB) executeCreateCollection(ctx context.Context, stmt *query.CreateCollectionStmt) (Result, error) {
	if err := db.catalog.CreateCollection(stmt); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// jsonExtractionLiteral is a CTAS value of a JSON extraction (j->'$.k')
// as the JSON text its JSON column stores: a string is a JSON string
// ("v"), not JSON text to parse, and a number stays JSON (a number
// literal would be refused, 3140).
func jsonExtractionLiteral(v interface{}) query.Expression {
	switch x := v.(type) {
	case int64:
		return &query.StringLiteral{Value: strconv.FormatInt(x, 10)}
	case uint64:
		return &query.StringLiteral{Value: strconv.FormatUint(x, 10)}
	case float64:
		return &query.StringLiteral{Value: query.MySQLJSONDoubleText(x)}
	case bool:
		return &query.StringLiteral{Value: strconv.FormatBool(x)}
	case query.JSONText:
		return &query.StringLiteral{Value: string(x)}
	}
	if text, ok := query.MySQLJSONText(v); ok {
		return &query.StringLiteral{Value: text}
	}
	return valueToLiteralExpr(v)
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
			catalog.NoteNote(&tableExistsError{name: stmt.Table}) // MySQL's note 1050
			return Result{RowsAffected: 0}, nil
		}
	}
	// MySQL reads the source rows as current (locking) reads, not
	// from a REPEATABLE READ transaction's read view.
	// Partitioned tables are read in index order, as MySQL's CTAS reads
	// them (catalog.BindOrderedPartitionReads).
	unbind := catalog.BindOrderedPartitionReads()
	rows, err := db.query(withinDataChange(withCurrentRead(ctx)), "", stmt.AsSelect, nil)
	unbind()
	if err != nil {
		return Result{}, err
	}
	cols := rows.Columns()
	declTypes := rows.declTypes
	origins := rows.ColumnOrigins()
	if u, isSetOp := stmt.AsSelect.(*query.UnionStmt); isSetOp {
		// The table's columns follow the operator (an INTERSECT column is
		// NOT NULL where either side's is), unlike the result's metadata.
		if cols := db.setOpColumnOrigins(u, false); len(cols) == len(origins) || origins == nil && len(cols) == len(rows.Columns()) {
			origins = cols
		}
	}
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
	if err := catalog.StrictConversionError(); err != nil {
		// A conversion a strict session refuses fails the statement
		// before the table is created, as in MySQL.
		return Result{}, err
	}

	collations := db.catalog.ResultCollations(stmt.AsSelect)
	var insertColumns []string
	var declared map[string]*query.ColumnDef
	{
		// As in MySQL, declared columns the query does not return come
		// first, then the query's columns in its order: declared ones with
		// their definition, the others typed from the values as in a
		// plain CTAS. Rows are inserted by column name. Keys and table
		// options apply with or without declared columns: `CREATE TABLE t
		// (PRIMARY KEY (id)) CHARSET=utf8 AS SELECT ...` (osTicket's
		// custom-data tables) lost its key, so ON DUPLICATE KEY UPDATE
		// into it failed.
		declared = make(map[string]*query.ColumnDef, len(stmt.Columns))
		for _, c := range stmt.Columns {
			if _, dup := declared[strings.ToLower(c.Name)]; dup {
				// (a INT, a FLOAT) SELECT ...: MySQL's 1060; the map kept
				// the last definition and created the table.
				return Result{}, fmt.Errorf("column %s already exists in table %s", c.Name, stmt.Table)
			}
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
				// An expression's wide string is TEXT/BLOB, and so is a set
				// operation's, which goes through a temporary table even
				// when it reads a column (MySQL: VARCHAR(600) UNION
				// VARCHAR(9) is text), while a derived table's column
				// reading a column keeps its type.
				if i < len(origins) && origins[i].OrgTable == "" && !origins[i].readsColumn || isSetOpOperand(stmt.AsSelect) {
					declTypes = ctasWideStringType(declTypes, i)
				}
				declTypes = ctasYearFunctionType(declTypes, stmt.AsSelect, i)
				declTypes = ctasGroupConcatType(declTypes, stmt.AsSelect, i)
				declTypes = ctasHybridTextType(declTypes, stmt.AsSelect, i)
				declTypes = ctasCastTextType(declTypes, stmt.AsSelect, i)
				declTypes = ctasNullType(declTypes, stmt.AsSelect, i)
				def := ctasNullability(ctasColumnDef(name, declTypes, data, i), stmt.AsSelect, origins, i)
				db.ctasColumnDefault(def, origins, i, selected)
				db.ctasSourceCollation(def, stmt, collations, i)
				create.Columns = append(create.Columns, def)
			}
		}
		if _, err := db.executeCreateTable(ctx, &create); err != nil {
			return Result{}, err
		}
		insertColumns = cols
	}

	inserted := int64(0)
	for _, row := range data {
		valExprs := make([]query.Expression, len(row))
		for j, v := range row {
			valExprs[j] = valueToLiteralExpr(v)
			if v != nil && j < len(declTypes) && declTypes[j] == jsonExtractDecl && declared[strings.ToLower(cols[j])] == nil {
				valExprs[j] = jsonExtractionLiteral(v)
			}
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

// ctasNullability gives a CTAS column NOT NULL when the result column is
// a NOT NULL column of a base table (not outer-joined) or COUNT, as MySQL
// does (`id int NOT NULL`; COUNT(*) is `bigint NOT NULL DEFAULT '0'`); every
// column was nullable.
// ctasSourceCollation gives CTAS text column i the collation the query
// gives it (a column's, MAX of a column's, ...) when it differs from the
// new table's, as MySQL keeps the source's character set (a utf8mb4
// column copied into a CHARSET=utf8 table stays utf8mb4).
func (db *DB) ctasSourceCollation(def *query.ColumnDef, stmt *query.CreateTableStmt, collations []string, i int) {
	if def == nil || def.Collation != "" || i >= len(collations) || collations[i] == "" || !ctasTextType(def) {
		return
	}
	target := strings.ToLower(stmt.Collation)
	if target == "" {
		target = db.catalog.DatabaseCollation()
	}
	if !strings.EqualFold(collations[i], target) {
		def.Collation = collations[i]
	}
}

// ctasNumericType reports a numeric column definition.
func ctasNumericType(def *query.ColumnDef) bool {
	t := strings.ToUpper(def.SQLType)
	for _, p := range []string{"TINYINT", "SMALLINT", "MEDIUMINT", "INT", "BIGINT", "DECIMAL", "NUMERIC", "DOUBLE", "FLOAT", "REAL"} {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return t == "" && (def.Type == query.TokenInteger || def.Type == query.TokenReal)
}

// ctasTextType reports a character column definition.
// ctasWideStringType turns an expression's VARCHAR(n) or VARBINARY(n)
// result longer than 512 characters into TEXT or BLOB, as MySQL creates
// CTAS columns (CONCAT of two VARCHAR(300) is a text column); a column
// copied from a table keeps its type.
// ctasYearFunctionType makes a YEAR(d) item a YEAR column, as MySQL's
// CREATE TABLE ... SELECT does, though the function's result is an
// integer everywhere else (BIGINT on the wire, AVG of it scale 4).
func ctasYearFunctionType(declTypes []string, sel query.Statement, i int) []string {
	s, ok := sel.(*query.SelectStmt)
	if !ok || i >= len(declTypes) || len(s.Columns) != len(declTypes) {
		return declTypes
	}
	item := s.Columns[i]
	if a, isAlias := item.(*query.AliasExpr); isAlias {
		item = a.Expr
	}
	if fc, isCall := item.(*query.FunctionCall); !isCall || !strings.EqualFold(fc.Name, "YEAR") || len(fc.Args) != 1 || fc.Extract {
		return declTypes
	}
	out := append([]string(nil), declTypes...)
	out[i] = "YEAR"
	return out
}

// ctasNullType makes a bare NULL item a VARBINARY(0) column, as MySQL's
// CREATE TABLE ... SELECT NULL AS z does (it was TEXT).
func ctasNullType(declTypes []string, sel query.Statement, i int) []string {
	if i < len(declTypes) && isSetOpOperand(sel) && setOpColumnAllNull(sel, i) {
		// A set operation of NULLs only is VARBINARY(0) too.
		out := append([]string(nil), declTypes...)
		out[i] = "VARBINARY(0)"
		return out
	}
	s, ok := sel.(*query.SelectStmt)
	if !ok || i >= len(declTypes) || len(s.Columns) != len(declTypes) {
		return declTypes
	}
	item := s.Columns[i]
	if a, isAlias := item.(*query.AliasExpr); isAlias {
		item = a.Expr
	}
	if _, isNull := item.(*query.NullLiteral); !isNull {
		return declTypes
	}
	out := append([]string(nil), declTypes...)
	out[i] = "VARBINARY(0)"
	return out
}

// ctasCastTextType sizes the CTAS column of a CAST(x AS CHAR) or
// CONVERT(x USING cs) item past VARCHAR's (LONGTEXT(n), longTextDecl) by
// n bytes, as MySQL creates it: CAST(text_col AS CHAR) is text, where
// UPPER(text_col) is longtext.
func ctasCastTextType(declTypes []string, sel query.Statement, i int) []string {
	s, ok := sel.(*query.SelectStmt)
	if !ok || i >= len(declTypes) || len(s.Columns) != len(declTypes) || plainLongText(declTypes[i]) == declTypes[i] {
		return declTypes
	}
	item := s.Columns[i]
	if a, isAlias := item.(*query.AliasExpr); isAlias {
		item = a.Expr
	}
	c, isCast := item.(*query.CastExpr)
	if !isCast || c.Length > 0 {
		return declTypes
	}
	switch strings.ToUpper(c.TypeName) {
	case "CHAR", "NCHAR", "VARCHAR":
	default:
		return declTypes
	}
	n, ok := typeLength(strings.ToUpper(declTypes[i]))
	if !ok {
		return declTypes
	}
	out := append([]string(nil), declTypes...)
	switch {
	case n <= 65535:
		out[i] = "TEXT"
	case n <= 16777215:
		out[i] = "MEDIUMTEXT"
	default:
		out[i] = "LONGTEXT"
	}
	return out
}

// ctasGroupConcatType sizes a GROUP_CONCAT item's CTAS column by
// group_concat_max_len characters of four bytes, as MySQL creates it
// (text, or mediumtext past 65,535 bytes; blobs alike), where its wire
// type is a LONG_BLOB.
func ctasGroupConcatType(declTypes []string, sel query.Statement, i int) []string {
	s, ok := sel.(*query.SelectStmt)
	if !ok || i >= len(declTypes) || len(s.Columns) != len(declTypes) {
		return declTypes
	}
	item := s.Columns[i]
	if a, isAlias := item.(*query.AliasExpr); isAlias {
		item = a.Expr
	}
	if sq, isSub := item.(*query.SubqueryExpr); isSub {
		item = scalarSubqueryItem(sq) // a scalar subquery takes its item's type
	}
	if fc, isCall := item.(*query.FunctionCall); !isCall || !strings.EqualFold(fc.Name, "GROUP_CONCAT") {
		return declTypes
	}
	decl := plainLongText(declTypes[i])
	bin := strings.EqualFold(decl, "LONGBLOB")
	if !bin && !strings.EqualFold(decl, "LONGTEXT") {
		return declTypes
	}
	n := catalog.BoundGroupConcatMaxLen()
	typ := ""
	switch bytes := 4 * n; {
	case n < 0 || bytes > 16777215:
		typ = "LONG"
	case bytes > 65535:
		typ = "MEDIUM"
	}
	out := append([]string(nil), declTypes...)
	if bin {
		out[i] = typ + "BLOB"
	} else {
		out[i] = typ + "TEXT"
	}
	return out
}

// scalarSubqueryItem is the one select item of sq without its alias, or
// nil.
func scalarSubqueryItem(sq *query.SubqueryExpr) query.Expression {
	if sq == nil || sq.Query == nil || len(sq.Query.Columns) != 1 {
		return nil
	}
	item := sq.Query.Columns[0]
	if a, ok := item.(*query.AliasExpr); ok {
		item = a.Expr
	}
	return item
}

// ctasHybridTextType gives the CTAS column of ANY_VALUE of a TEXT column,
// or of a scalar subquery of one (or of MIN/MAX/ANY_VALUE of one), the
// type of four times its length, as MySQL's hybrid item creates it
// (TINYTEXT is varchar(255), TEXT mediumtext, MEDIUMTEXT longtext);
// MIN/MAX of the column keep its type.
func ctasHybridTextType(declTypes []string, sel query.Statement, i int) []string {
	s, ok := sel.(*query.SelectStmt)
	if !ok || i >= len(declTypes) || len(s.Columns) != len(declTypes) {
		return declTypes
	}
	item := s.Columns[i]
	if a, isAlias := item.(*query.AliasExpr); isAlias {
		item = a.Expr
	}
	isColumn := func(e query.Expression) bool {
		switch e.(type) {
		case *query.Identifier, *query.QualifiedIdentifier:
			return true
		}
		return false
	}
	columnCall := func(e query.Expression, names ...string) bool {
		fc, isCall := e.(*query.FunctionCall)
		if !isCall || len(fc.Args) != 1 || !isColumn(fc.Args[0]) {
			return false
		}
		for _, n := range names {
			if strings.EqualFold(fc.Name, n) {
				return true
			}
		}
		return false
	}
	hybrid := columnCall(item, "ANY_VALUE")
	if sq, isSub := item.(*query.SubqueryExpr); isSub {
		in := scalarSubqueryItem(sq)
		hybrid = isColumn(in) || columnCall(in, "MIN", "MAX", "ANY_VALUE")
	}
	if !hybrid {
		return declTypes
	}
	wider := map[string]string{"TINYTEXT": "VARCHAR(255)", "TEXT": "MEDIUMTEXT", "MEDIUMTEXT": "LONGTEXT"}[strings.ToUpper(declTypes[i])]
	if wider == "" {
		return declTypes
	}
	out := append([]string(nil), declTypes...)
	out[i] = wider
	return out
}

func ctasWideStringType(declTypes []string, i int) []string {
	if i >= len(declTypes) {
		return declTypes
	}
	upper := strings.ToUpper(declTypes[i])
	base, wide := hintBase(upper), ""
	switch base {
	case "VARCHAR":
		wide = "TEXT"
	case "VARBINARY":
		wide = "BLOB"
	default:
		return declTypes
	}
	if n, ok := typeLength(upper); !ok || n <= 512 {
		return declTypes
	}
	out := append([]string(nil), declTypes...)
	out[i] = wide
	return out
}

// ctasStringDefaultType reports a string column MySQL gives an empty
// string DEFAULT when CTAS makes it NOT NULL: CHAR/VARCHAR/BINARY/
// VARBINARY/ENUM/SET, not TEXT or BLOB (they take no literal default).
func ctasStringDefaultType(def *query.ColumnDef) bool {
	switch hintBase(strings.ToUpper(def.SQLType)) {
	case "VARCHAR", "CHAR", "BINARY", "VARBINARY", "ENUM", "SET":
		return true
	}
	return false
}

func ctasTextType(def *query.ColumnDef) bool {
	t := strings.ToUpper(def.SQLType)
	for _, p := range []string{"VARCHAR", "CHAR", "TEXT", "TINYTEXT", "MEDIUMTEXT", "LONGTEXT", "ENUM", "SET"} {
		if strings.HasPrefix(t, p) {
			return true
		}
	}
	return false
}

func ctasNullability(def *query.ColumnDef, sel query.Statement, origins []ColumnOrigin, i int) *query.ColumnDef {
	if def == nil || i >= len(origins) || !origins[i].NotNull {
		return def
	}
	def.NotNull = true
	if _, ok := sel.(*query.SelectStmt); ok {
		if def.Default == nil && origins[i].OrgTable == "" && !origins[i].readsColumn {
			// A NOT NULL expression column defaults to 0 or '' (COUNT(*)
			// is `bigint NOT NULL DEFAULT '0'`, 'abc' `varchar(3) NOT
			// NULL DEFAULT ''`), as MySQL creates it.
			switch {
			case ctasStringDefaultType(def):
				def.Default = &query.StringLiteral{Value: ""}
			case ctasNumericType(def):
				def.Default = &query.NumberLiteral{Value: 0, Raw: "0"}
			case strings.HasPrefix(strings.ToUpper(strings.TrimSpace(def.SQLType)), "TIME") &&
				!strings.HasPrefix(strings.ToUpper(strings.TrimSpace(def.SQLType)), "TIMESTAMP"):
				// CURTIME() is `time NOT NULL DEFAULT '00:00:00'`; a DATE
				// or DATETIME gets none (no zero date in strict mode).
				def.Default = &query.StringLiteral{Value: "00:00:00"}
			}
		}
	}
	return def
}

// ctasColumnDefault gives CTAS column i the DEFAULT and ON UPDATE of the
// base-table column it reads, as MySQL copies them (`n varchar(20) NOT
// NULL DEFAULT 'n/a'`, `ts ... DEFAULT CURRENT_TIMESTAMP ON UPDATE
// CURRENT_TIMESTAMP`); an AUTO_INCREMENT column becomes NOT NULL DEFAULT
// 0. Every default was lost, so an INSERT into the copy that relied on
// one failed (1364). An expression default naming a column the query does
// not return is left out.
func (db *DB) ctasColumnDefault(def *query.ColumnDef, origins []ColumnOrigin, i int, selected map[string]bool) {
	if def == nil || def.Default != nil || i >= len(origins) || origins[i].OrgTable == "" || origins[i].OrgName == "" {
		return
	}
	t, err := db.catalog.GetTable(origins[i].OrgTable)
	if err != nil {
		return
	}
	for _, col := range t.Columns {
		if !strings.EqualFold(col.Name, origins[i].OrgName) {
			continue
		}
		if col.AutoIncrement {
			if def.NotNull {
				def.Default = &query.NumberLiteral{Value: 0, Raw: "0"}
			}
			return
		}
		if col.Default != "" {
			if e, err := query.ParseExpression(col.Default); err == nil && ctasDefaultColumnsSelected(e, selected) {
				def.Default = e
				def.DefaultParenthesized = col.DefaultIsExpr
			}
		}
		if col.OnUpdate != "" {
			if e, err := query.ParseExpression(col.OnUpdate); err == nil && ctasDefaultColumnsSelected(e, selected) {
				def.OnUpdate = e
			}
		}
		return
	}
}

// ctasDefaultColumnsSelected reports whether every column e names is one
// the CTAS query returns.
func ctasDefaultColumnsSelected(e query.Expression, selected map[string]bool) bool {
	ok := true
	holder := struct{ E query.Expression }{e}
	walkUpsertColumns(reflect.ValueOf(&holder).Elem().Field(0), func(v reflect.Value) bool {
		if _, column := columnRefParts(v.Interface().(query.Expression)); column != "" {
			if !selected[strings.ToLower(column)] {
				ok = false
			}
			return true
		}
		return false
	})
	return ok
}

// ctasColumnDef defines CTAS result column i: with the declared type of
// the column it reads (a plain column reference, MIN/MAX of one, SUM/AVG
// of a DECIMAL: VARCHAR(10), DECIMAL(32,2), ENUM(...)), as MySQL does, and
// otherwise with a type inferred from the values (VARCHAR columns became
// TEXT and DECIMAL ones REAL).
func ctasColumnDef(name string, declTypes []string, data [][]interface{}, i int) *query.ColumnDef {
	if i < len(declTypes) && plainLongText(declTypes[i]) != declTypes[i] {
		declTypes = append([]string(nil), declTypes...)
		declTypes[i] = plainLongText(declTypes[i]) // UPPER(text_col): a longtext column, as MySQL makes it
	}
	if i < len(declTypes) && declTypes[i] == jsonExtractDecl {
		declTypes = append([]string(nil), declTypes...)
		declTypes[i] = "JSON"
	}
	if i < len(declTypes) && declTypes[i] == temporalStringDecl {
		declTypes = append([]string(nil), declTypes...)
		declTypes[i] = columnDeclType(declTypes[i])
	}
	if i < len(declTypes) {
		if t, ok := integerDeclColumnType(declTypes[i]); ok {
			declTypes = append([]string(nil), declTypes...)
			declTypes[i] = t
		}
	}
	if i < len(declTypes) && isTemporalDecl(declTypes[i]) {
		// NOW(), CURDATE(), d + INTERVAL 1 DAY, ...: the DATE, DATETIME(fsp)
		// or TIME(fsp) their values have, as the protocol declares them
		// (temporalHint), else the one MySQL gives the expression; such
		// columns were TEXT.
		static := temporalDeclStatic(declTypes[i])
		declTypes = append([]string(nil), declTypes...)
		declTypes[i] = temporalHint(data, i)
		if declTypes[i] == "" {
			declTypes[i] = static // no values to read the kind from
		}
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
	if stmt.RenameStatement && db.renamesView(stmt) {
		return db.executeRenameWithViews(ctx, stmt)
	}
	if err := checkStorageEngine(ctx, stmt.Engine, stmt.Table, false); err != nil {
		return Result{}, err
	}
	nullable := db.catalog.NullableUniqueKeyColumns(stmt.Table)
	res, err := db.executeAlterTableActions(ctx, stmt)
	if err == nil && stmt.Action != "RENAME_TABLE" {
		// The statement's implicit transaction undoes the actions.
		err = db.catalog.TableDefinitionLimitError(stmt.Table)
	}
	if err == nil && stmt.Action != "RENAME_TABLE" {
		primaryAdded, notNull := alterPrimaryKeyAdded(stmt)
		db.catalog.ResetNullPartKeys(stmt.Table, nullable, primaryAdded, notNull)
	}
	return res, err
}

// dropAlterIndex removes an index by its catalog name after checking
// foreign keys, including replacements deferred to the end of ALTER.
func (db *DB) dropAlterIndex(ctx context.Context, stmt *query.AlterTableStmt, name string) error {
	var err error
	if db.catalog.IndexNeededByForeignKey(name) {
		if !deferredForeignKeyDrop(ctx, stmt.ConstraintName) {
			return foreignKeyIndexDropError(stmt.ConstraintName)
		}
		err = db.catalog.DropIndexForReplacement(name, nil)
	} else {
		err = db.catalog.DropIndex(name)
	}
	if err != nil {
		if errors.Is(err, catalog.ErrIndexNotFound) {
			return fmt.Errorf("Can't DROP '%s'; check that column/key exists", stmt.ConstraintName) //nolint:staticcheck // MySQL's message (1091)
		}
		return err
	}
	db.dropFunctionalColumns(stmt.Table, name)
	return nil
}

func (db *DB) executeAlterTableActions(ctx context.Context, stmt *query.AlterTableStmt) (Result, error) {
	// ALTER TABLE t a, b, ...: the actions in order, stopping at the first
	// failure; the statement's implicit transaction (execute) then undoes
	// the ones before it, as MySQL's atomic DDL leaves the table unchanged.
	if err := db.alterTargetError(stmt.Table); err != nil {
		return Result{}, err
	}
	if err := db.renamedColumnCheckError(stmt); err != nil {
		return Result{}, err
	}
	if len(stmt.More) == 0 {
		// MODIFY a ... AFTER a is 1054, and RENAME INDEX z TO c of a
		// missing z is 1176, before c's 1061.
		if err := db.checkAlterColumnActions(stmt.Table, []*query.AlterTableStmt{stmt}); err != nil {
			return Result{}, err
		}
		if stmt.Action == "RENAME_INDEX" {
			if err := db.checkAlterKeyNames(stmt.Table, []*query.AlterTableStmt{stmt}); err != nil {
				return Result{}, err
			}
		}
	}
	if len(stmt.More) > 0 {
		head := *stmt
		head.More = nil
		actions := append([]*query.AlterTableStmt{&head}, stmt.More...)
		actions = db.dropRepeatedCheckDrops(stmt.Table, actions)
		if err := catalog.AlterGeneratedDefaultError(actions); err != nil {
			return Result{}, err
		}
		if err := db.checkAlterColumnActions(stmt.Table, actions); err != nil {
			if strings.HasPrefix(err.Error(), "Can't DROP") {
				// MySQL refuses a dropped column a foreign key needs
				// (1828/1829) before it looks for missing drop targets.
				if fkErr := db.droppedForeignKeyColumn(stmt.Table, actions); fkErr != nil {
					return Result{}, fkErr
				}
			}
			return Result{}, err
		}
		if err := db.droppedForeignKeyColumn(stmt.Table, actions); err != nil {
			return Result{}, err
		}
		if err := db.checkAlterKeyNames(stmt.Table, actions); err != nil {
			return Result{}, err
		}
		if err := db.checkAlterAddedNames(stmt.Table, actions); err != nil {
			return Result{}, err
		}
		if err := db.droppedIndexUnserved(stmt.Table, actions); err != nil {
			return Result{}, err
		}
		// MySQL prepares the foreign keys over every new column
		// definition before defaults and rows (3780 first): the keys
		// the statement adds before a copy's 1846, its existing ones
		// after.
		var changes []query.ColumnDef
		var oldNames []string
		var added []query.ForeignKeyDef
		for _, a := range actions {
			if a.Action == "ADD_CONSTRAINT" && a.ForeignKey != nil {
				fk := *a.ForeignKey
				if fk.Name == "" {
					fk.Name = a.ConstraintName
				}
				added = append(added, fk)
			}
			if a.Action == "MODIFY" || a.Action == "CHANGE" {
				old := a.OldName
				if a.Action == "MODIFY" || old == "" {
					old = a.Column.Name
				}
				changes = append(changes, a.Column)
				oldNames = append(oldNames, old)
			}
		}
		if err := db.catalog.ForeignKeyTypesAfterModify(stmt.Table, changes, oldNames, added, false); err != nil {
			return Result{}, err
		}
		// MySQL resolves added CHECK expressions after everything else
		// and refuses a copy that renames a foreign key's column (1846)
		// once the new definition is prepared: both are worked out on
		// the table as it is, and reported after the actions ran (the
		// statement's implicit transaction undoes them).
		checkErr := db.checkAddedCheckColumns(stmt.Table, actions)
		copyErr := db.checkCopyAlgorithm(stmt.Table, actions)
		if checkErr != nil {
			kept := actions[:0:0]
			for _, a := range actions {
				if a.Action != "ADD_CONSTRAINT" || a.ConstraintCheck == nil {
					kept = append(kept, a)
				}
			}
			actions = kept
		}
		if err := db.checkOnlineDDL(stmt.Table, actions); err != nil {
			return Result{}, err
		}
		if err := db.missingReferencedTable(stmt.Table, actions); err != nil {
			return Result{}, err
		}
		if copyErr == nil {
			if err := db.catalog.ForeignKeyTypesAfterModify(stmt.Table, changes, oldNames, nil, true); err != nil {
				return Result{}, err
			}
		}
		deferredErr := copyErr
		if deferredErr == nil {
			deferredErr = checkErr
		}
		actions = db.dropGeneratedFirst(stmt.Table, dropPrimaryKeyFirst(orderAlterActions(actions)))
		fkCheck := db.newAlterForeignKeyCheck(stmt.Table)
		for _, a := range actions {
			fkCheck.mayServe = fkCheck.mayServe || alterMayServeForeignKey(a)
			if a.Action == "ADD_CONSTRAINT" && a.ForeignKey != nil {
				fkCheck.added = append(fkCheck.added, a.ForeignKey.Columns)
			}
		}
		ctx = context.WithValue(ctx, alterForeignKeyCheckKey{}, fkCheck)
		if readd := readdedColumns(actions); readd != nil {
			ctx = context.WithValue(ctx, alterReaddedKey{}, readd)
		}
		ctx = catalog.WithForeignKeyNameFloor(ctx, db.catalog.ForeignKeyNameFloor(stmt.Table))
		var converted []string // MySQL's copy converts these columns together
		for _, a := range actions {
			if a.Action == "MODIFY" || a.Action == "CHANGE" {
				converted = append(converted, a.Column.Name, a.OldName)
			}
		}
		defer catalog.BindAlterConvertedColumns(converted)()
		replaced := -1 // the ADD PRIMARY KEY a DROP PRIMARY KEY took over
		for i, action := range actions {
			if i == replaced {
				continue
			}
			if action.Action == "DROP_PRIMARY_KEY" {
				if add := nextAddPrimaryKey(actions, i); add >= 0 {
					// MySQL applies the pair as one key change.
					if err := db.replacePrimaryKey(stmt.Table, actions[add].ConstraintColumns, actions[add].ConstraintColumnOptions); err != nil {
						return Result{}, err
					}
					replaced = add
					continue
				}
			}
			if _, err := db.executeAlterTable(ctx, action); err != nil {
				if deferredErr != nil && alterCopyPhaseError(err, copyErr != nil) {
					return Result{}, deferredErr
				}
				return Result{}, err
			}
		}
		if err := fkCheck.finish(db); err != nil {
			return Result{}, err
		}
		return Result{}, deferredErr
	}
	switch stmt.Action {
	case "ADD_INDEX":
		name, key, err := db.newIndexWithOptions(stmt.Table, stmt.ConstraintName, stmt.ConstraintColumns, stmt.ConstraintColumnOptions)
		if err != nil {
			return Result{}, err
		}
		idx := &query.CreateIndexStmt{
			Index:         name,
			KeyName:       key,
			Table:         stmt.Table,
			Columns:       stmt.ConstraintColumns,
			ColumnOptions: stmt.ConstraintColumnOptions,
			Comment:       stmt.ConstraintComment,
			Unique:        stmt.ConstraintType == "UNIQUE",
			Spatial:       stmt.Spatial,
			Invisible:     stmt.ConstraintInvisible,
		}
		if err := db.createUserIndex(idx); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	case "ADD_FULLTEXT":
		first := !db.catalog.HasFullTextIndex(stmt.Table)
		name, err := db.createNamedFullTextIndex(stmt.Table, stmt.ConstraintName, stmt.ConstraintColumns, stmt.ConstraintParser, stmt.ConstraintComment)
		if err != nil {
			return Result{}, err
		}
		db.noteFullTextAdded(stmt.Table, name, first)
		return Result{}, nil
	case "DROP_INDEX":
		if name := db.fullTextIndexOnTable(stmt.Table, stmt.ConstraintName); name != "" {
			if err := db.catalog.DropFTSIndex(name); err != nil {
				return Result{}, err
			}
			return Result{}, nil
		}
		name, ok := db.indexToDrop(stmt.Table, stmt.ConstraintName)
		if !ok {
			return Result{}, fmt.Errorf("Can't DROP '%s'; check that column/key exists", stmt.ConstraintName) //nolint:staticcheck // MySQL's message (1091)
		}
		return Result{}, db.dropAlterIndex(ctx, stmt, name)
	case "ADD_PRIMARY_KEY":
		return Result{}, db.addPrimaryKey(stmt.Table, stmt.ConstraintColumns, stmt.ConstraintColumnOptions)
	case "DROP_PRIMARY_KEY":
		if requirePrimaryKey(sessionFrom(ctx)) {
			return Result{}, errPrimaryKeyRequired
		}
		if err := db.catalog.AlterTablePrimaryKey(stmt.Table, nil); err != nil {
			return Result{}, err
		}
		if err := db.dropPrimaryKeyFoldIndex(stmt.Table); err != nil {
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
		if stmt.Column.Unique && !modify.Column.PrimaryKey && !addKey {
			// MySQL adds a unique key for a column UNIQUE of MODIFY or
			// CHANGE even when the column has one (name, then name_2):
			// Kanboard's migrations drop both by those names.
			if _, err := db.indexUniqueColumnNamed(stmt.Table, stmt.Column.Name, ""); err != nil {
				return Result{}, err
			}
		}
		if _, err := db.indexUniqueColumns(stmt.Table); err != nil {
			return Result{}, err
		}
		if addKey {
			if err := db.addPrimaryKey(stmt.Table, []string{stmt.Column.Name}, nil); err != nil {
				return Result{}, err
			}
		}
		return db.moveAlteredColumn(stmt)
	case "MOVE_COLUMN":
		// FIRST / AFTER of a MODIFY or CHANGE, placed by orderColumnActions.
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
	case "CONVERT_CHARSET":
		return Result{}, db.catalog.ConvertTableCharset(stmt.Table, stmt.TableCollation)
	case "TABLE_OPTIONS":
		if err := db.catalog.SetTableOptions(stmt.Table, stmt.TableCollation, stmt.TableComment, stmt.TableOptions); err != nil {
			return Result{}, err
		}
		if stmt.AutoIncrement >= 0 {
			if err := db.catalog.SetAutoIncrementStart(stmt.Table, stmt.AutoIncrement); err != nil {
				return Result{}, err
			}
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
			if err := db.addPrimaryKey(stmt.Table, []string{add.Column.Name}, nil); err != nil {
				cleanup := &query.AlterTableStmt{Table: stmt.Table, Action: "DROP", Column: add.Column}
				if cleanupErr := db.catalog.AlterTableDropColumn(cleanup); cleanupErr != nil {
					return Result{}, fmt.Errorf("%w; cleanup failed: %v", err, cleanupErr)
				}
				return Result{}, err
			}
		} else if err := db.catalog.AlterTableAddColumn(stmt); err != nil {
			return Result{}, err
		}
		if readd, _ := ctx.Value(alterReaddedKey{}).(map[string][]*query.CreateIndexStmt); readd != nil {
			for _, idx := range readd[strings.ToLower(stmt.Column.Name)] {
				if err := db.catalog.CreateIndex(idx); err != nil {
					return Result{}, err
				}
			}
			delete(readd, strings.ToLower(stmt.Column.Name))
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
		dropped := stmt.Column.Name
		if dropped == "" {
			dropped = stmt.NewName
		}
		if err := db.catalog.ColumnUsedByForeignKey(stmt.Table, dropped); err != nil {
			return Result{}, err
		}
		if err := db.dropPrimaryKeyColumn(stmt); err != nil {
			return Result{}, err
		}
		narrowed := db.catalog.IndexesNarrowedByDrop(stmt.Table, dropped)
		readd, _ := ctx.Value(alterReaddedKey{}).(map[string][]*query.CreateIndexStmt)
		if kept, ok := readd[strings.ToLower(dropped)]; ok && kept == nil {
			// The statement adds a column of this name: its indexes stay
			// whole over the new column (restoreReaddedIndexes).
			readd[strings.ToLower(dropped)] = db.catalog.IndexesOverColumn(stmt.Table, dropped)
			narrowed = nil
		}
		if err := db.catalog.AlterTableDropColumn(stmt); err != nil {
			return Result{}, err
		}
		// Indexes over the column and others keep the others, as in
		// MySQL; a UNIQUE one whose rest repeats fails the statement,
		// whose implicit transaction undoes the drop.
		for _, idx := range narrowed {
			if err := db.catalog.CreateIndex(idx); err != nil {
				return Result{}, err
			}
		}
		if len(narrowed) > 0 {
			// A generated foreign key index a narrowed key now covers goes,
			// as MySQL drops it.
			if err := db.dropRedundantImplicitIndexes(stmt.Table, ""); err != nil {
				return Result{}, err
			}
		}
	case "RENAME_TABLE":
		if stmt.NewName == stmt.Table && !stmt.RenameStatement {
			break // ALTER TABLE t RENAME TO t changes nothing, as in MySQL
		}
		if err := db.catalog.AlterTableRename(stmt); err != nil {
			if strings.HasSuffix(err.Error(), "' already exists") {
				return Result{}, &tableExistsError{name: stmt.NewName} // MySQL's 1050
			}
			return Result{}, err
		}
	case "RENAME_COLUMN":
		if err := db.catalog.AlterTableRenameColumn(stmt); err != nil {
			return Result{}, err
		}
	case "INDEX_VISIBILITY":
		// ALTER INDEX ... VISIBLE/INVISIBLE of an existing index (MySQL's
		// 1176 otherwise): recorded and reported (SHOW CREATE TABLE,
		// STATISTICS.IS_VISIBLE); the index stays maintained.
		name := db.indexNameOnTable(stmt.Table, stmt.OldName)
		if idx, err := db.catalog.GetIndex(name); err != nil || !strings.EqualFold(idx.TableName, stmt.Table) || idx.Hidden {
			return Result{}, fmt.Errorf("Key '%s' doesn't exist in table '%s'", stmt.OldName, stmt.Table) //nolint:staticcheck // MySQL's message (1176)
		}
		if err := db.catalog.SetIndexInvisible(name, stmt.ConstraintInvisible); err != nil {
			return Result{}, err
		}
	case "RENAME_INDEX":
		// Index names are catalog-wide: the new name is kept when free and
		// prefixed with the table name otherwise, as for CREATE INDEX.
		oldName := db.indexNameOnTable(stmt.Table, stmt.OldName)
		if strings.EqualFold(stmt.OldName, stmt.NewName) {
			// Same name (perhaps another case): the in-table name only.
			if err := db.catalog.RenameIndexAs(stmt.Table, oldName, oldName, stmt.NewName); err != nil {
				return Result{}, err
			}
			break
		}
		newName, key, err := db.newIndex(stmt.Table, stmt.NewName, nil)
		if err != nil {
			return Result{}, err
		}
		if err := db.catalog.RenameIndexAs(stmt.Table, oldName, newName, key); err != nil {
			return Result{}, err
		}
	case "ADD_CONSTRAINT":
		if strings.EqualFold(stmt.ConstraintType, "FOREIGN KEY") {
			if err := db.catalog.AlterTableAddForeignKeyConstraint(ctx, stmt); err != nil {
				return Result{}, err
			}
			if err := db.indexAddedForeignKey(stmt.Table); err != nil {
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
		name, key, err := db.newIndexWithOptions(stmt.Table, stmt.ConstraintName, stmt.ConstraintColumns, stmt.ConstraintColumnOptions)
		if err != nil {
			return Result{}, err
		}
		idx := &query.CreateIndexStmt{
			Index:         name,
			KeyName:       key,
			Table:         stmt.Table,
			Columns:       stmt.ConstraintColumns,
			ColumnOptions: stmt.ConstraintColumnOptions,
			Comment:       stmt.ConstraintComment,
			Unique:        true,
			Invisible:     stmt.ConstraintInvisible,
		}
		if err := db.createUserIndex(idx); err != nil {
			return Result{}, err
		}
	case "ALTER_CHECK":
		if err := db.catalog.AlterCheckEnforcement(stmt.Table, stmt.ConstraintName, !stmt.ConstraintNotEnforced); err != nil {
			return Result{}, err
		}
	case "DROP_CONSTRAINT":
		if stmt.ConstraintType == "CHECK" {
			return Result{}, db.catalog.DropCheckConstraint(stmt.Table, stmt.ConstraintName)
		}
		if stmt.ConstraintType == "" {
			def, err := db.catalog.GetTable(stmt.Table)
			if err != nil {
				return Result{}, err
			}
			idx, err := db.constraintIndex(def, stmt.ConstraintName)
			if err != nil {
				return Result{}, err
			}
			if idx != "" {
				return Result{}, db.dropAlterIndex(ctx, stmt, idx)
			}
		}
		if err := db.catalog.DropTableConstraint(stmt.Table, stmt.ConstraintName); err != nil {
			if errors.Is(err, catalog.ErrIndexNotFound) && stmt.ConstraintType == "FOREIGN KEY" {
				return Result{}, fmt.Errorf("Can't DROP '%s'; check that column/key exists", stmt.ConstraintName) //nolint:staticcheck // MySQL's message (1091)
			}
			return Result{}, err
		}
	case "ENABLE_RLS":
		if err := db.catalog.EnableRLSTable(stmt.Table); err != nil {
			return Result{}, err
		}
	case "KEYS_HINT":
		t, err := db.catalog.GetTable(stmt.Table)
		if err != nil {
			return Result{}, err
		}
		if stmt.KeysToggle && !t.Temporary {
			// InnoDB has no DISABLE/ENABLE KEYS (indexes are always kept).
			catalog.NoteNote(fmt.Errorf("Table storage engine for '%s' doesn't have this option", stmt.Table)) //nolint:staticcheck // MySQL's message (1031)
		}
	case "ADD_PARTITION":
		if err := db.catalog.AddPartitions(stmt.Table, stmt.NewPartitions); err != nil {
			return Result{}, err
		}
	case "DROP_PARTITION":
		if err := db.catalog.DropPartitions(stmt.Table, stmt.PartitionNames); err != nil {
			return Result{}, err
		}
	case "PARTITION_BY":
		if err := db.catalog.RepartitionTable(stmt.Table, stmt.NewPartitions); err != nil {
			return Result{}, err
		}
	case "REMOVE_PARTITIONING":
		if err := db.catalog.RepartitionTable(stmt.Table, nil); err != nil {
			return Result{}, err
		}
	case "REORGANIZE_PARTITION":
		if err := db.catalog.ReorganizePartitions(stmt.Table, stmt.PartitionNames, stmt.NewPartitions); err != nil {
			return Result{}, err
		}
	case "TRUNCATE_PARTITION":
		if err := db.catalog.TruncatePartitions(stmt.Table, stmt.PartitionNames); err != nil {
			return Result{}, err
		}
	case "COALESCE_PARTITION":
		if err := db.catalog.CoalescePartitions(stmt.Table, stmt.PartitionCount); err != nil {
			return Result{}, err
		}
	case "ADD_PARTITION_COUNT":
		if err := db.catalog.AddPartitionCount(stmt.Table, stmt.PartitionCount); err != nil {
			return Result{}, err
		}
	case "EXCHANGE_PARTITION":
		if err := db.catalog.ExchangePartition(stmt.Table, stmt.PartitionNames[0], stmt.ExchangeTable, stmt.WithoutValidation); err != nil {
			return Result{}, err
		}
	case "REBUILD_PARTITION":
		// InnoDB rebuilds the partitions; the trees here need nothing.
		unknown, err := db.catalog.PartitionsUnknown(stmt.Table, stmt.PartitionNames)
		if err != nil {
			return Result{}, err
		}
		if unknown {
			return Result{}, fmt.Errorf("Error in list of partitions to REBUILD") //nolint:staticcheck // MySQL's message (1507)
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

// renamedColumnCheckError is MySQL's 3959 for an ALTER TABLE renaming a
// column a CHECK it keeps reads, found before the other actions' errors
// (a MODIFY of the old name's 1054, a missing index's 1091, a taken
// name's 1060).
func (db *DB) renamedColumnCheckError(stmt *query.AlterTableStmt) error {
	actions := append([]*query.AlterTableStmt{stmt}, stmt.More...)
	var renamed []string
	dropped, droppedCols := map[string]bool{}, map[string]bool{}
	for _, a := range actions {
		switch a.Action {
		case "RENAME_COLUMN":
			if !strings.EqualFold(a.OldName, a.NewName) {
				renamed = append(renamed, a.OldName)
			}
		case "CHANGE":
			if a.OldName != "" && a.Column.Name != "" && !strings.EqualFold(a.OldName, a.Column.Name) {
				renamed = append(renamed, a.OldName)
			}
		case "DROP_CONSTRAINT":
			if a.ConstraintType == "CHECK" || a.ConstraintType == "" {
				dropped[strings.ToLower(a.ConstraintName)] = true
			}
		case "DROP":
			droppedCols[strings.ToLower(a.NewName)] = true
		}
	}
	// A column the statement drops is never renamed: the rename's 1054
	// comes instead.
	kept := renamed[:0]
	for _, col := range renamed {
		if !droppedCols[strings.ToLower(col)] {
			kept = append(kept, col)
		}
	}
	renamed = kept
	if len(renamed) == 0 {
		return nil
	}
	if len(dropped) > 0 {
		// A DROP CONSTRAINT naming a foreign key or index is no CHECK.
		def, err := db.catalog.GetTable(stmt.Table)
		if err != nil {
			return nil
		}
		for _, fk := range def.ForeignKeys {
			delete(dropped, strings.ToLower(fk.Name))
		}
		for n := range dropped {
			if db.tableHasIndexNamed(stmt.Table, n) {
				delete(dropped, n)
			}
		}
	}
	for _, col := range renamed {
		if err := db.catalog.RenamedColumnCheckError(stmt.Table, col, dropped); err != nil {
			return err
		}
	}
	return nil
}

// missingReferencedTable is MySQL's 1824 for an ALTER TABLE adding a
// foreign key to a table that does not exist while foreign key checks are
// on, found after the statement's other definition errors and before it
// copies a row (a MODIFY's 1366).
func (db *DB) missingReferencedTable(table string, actions []*query.AlterTableStmt) error {
	if db.catalog.ForeignKeyChecksOff() {
		return nil
	}
	for _, a := range actions {
		if a.Action != "ADD_CONSTRAINT" || a.ForeignKey == nil {
			continue
		}
		ref := a.ForeignKey.ReferencedTable
		if ref == "" || strings.EqualFold(ref, table) {
			continue
		}
		if _, isTable := db.catalog.ColumnExists(ref, ""); !isTable {
			return fmt.Errorf("Failed to open the referenced table '%s'", ref) //nolint:staticcheck // MySQL's message (1824)
		}
	}
	return nil
}

// alterTargetError is MySQL's error for ALTER TABLE or DROP INDEX ... ON
// a name that is no base table, checked before the actions: 1347 for a
// view, 1146 when nothing has the name (DROP INDEX gave 1091 and RENAME
// INDEX 1176).
func (db *DB) alterTargetError(table string) error {
	if table == "" {
		return nil
	}
	if _, isTable := db.catalog.ColumnExists(table, ""); isTable {
		return nil
	}
	if v, err := db.catalog.GetView(table); err == nil && v != nil {
		return fmt.Errorf("'%s' is not BASE TABLE", table) //nolint:staticcheck // MySQL's message (1347)
	}
	return catalog.ErrTableNotFound
}

// executeCreateIndex executes CREATE INDEX
func (db *DB) executeCreateIndex(ctx context.Context, stmt *query.CreateIndexStmt) (Result, error) {
	res, err := db.executeCreateIndexOnly(ctx, stmt)
	if err == nil && stmt.Table != "" {
		db.catalog.ResetNullPartKeys(stmt.Table, nil, false, nil) // an ALTER TABLE in MySQL
	}
	return res, err
}

func (db *DB) executeCreateIndexOnly(ctx context.Context, stmt *query.CreateIndexStmt) (Result, error) {
	if _, isTable := db.catalog.ColumnExists(stmt.Table, ""); !isTable && stmt.Table != "" {
		if v, err := db.catalog.GetView(stmt.Table); err == nil && v != nil {
			return Result{}, fmt.Errorf("'%s' is not BASE TABLE", stmt.Table) //nolint:staticcheck // MySQL's message (1347)
		}
	}
	if stmt.Table != "" && !stmt.Hidden {
		if stmt.IfNotExists {
			if names, implicit := db.tableKeyNames(stmt.Table); names[strings.ToLower(stmt.Index)] != "" && !implicit[strings.ToLower(stmt.Index)] {
				return Result{}, nil
			}
		}
		name, key, err := db.newIndexWithOptions(stmt.Table, stmt.Index, stmt.Columns, stmt.ColumnOptions)
		if err != nil {
			return Result{}, err
		}
		named := *stmt // the statement may be cached
		named.Index, named.KeyName = name, key
		stmt = &named
	}
	if stmt.Table != "" && !stmt.Hidden {
		functional := 0
		for _, col := range stmt.Columns {
			if query.IsFunctionalKeyPart(col) {
				functional++
			}
		}
		limited := *stmt // the comment may be cut
		if err := db.catalog.NewIndexLimitError(stmt.Table, indexDisplayName(stmt), len(stmt.Columns), functional, &limited.Comment); err != nil {
			return Result{}, err
		}
		stmt = &limited
	}
	if err := db.createUserIndex(stmt); err != nil {
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// indexDisplayName is the name an index statement gives in the table.
func indexDisplayName(stmt *query.CreateIndexStmt) string {
	if stmt.KeyName != "" {
		return stmt.KeyName
	}
	return stmt.Index
}

// executeCreateView executes CREATE VIEW
// viewDuplicateColumn returns a column name a view would have twice (its
// column list, else its select list's names), as MySQL refuses (1060).
func viewDuplicateColumn(stmt *query.CreateViewStmt) string {
	names := stmt.Columns
	if len(names) == 0 && stmt.Query != nil {
		for _, item := range stmt.Query.Columns {
			switch c := item.(type) {
			case *query.AliasExpr:
				names = append(names, c.Alias)
			case *query.Identifier:
				names = append(names, c.Name)
			case *query.QualifiedIdentifier:
				names = append(names, c.Column)
			}
		}
	}
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		k := strings.ToLower(n)
		if seen[k] {
			return n
		}
		seen[k] = true
	}
	return ""
}

func (db *DB) executeCreateView(ctx context.Context, stmt *query.CreateViewStmt) (Result, error) {
	if stmt.Query != nil && len(stmt.Query.Into) > 0 {
		return Result{}, fmt.Errorf("View's SELECT contains a 'INTO' clause") //nolint:staticcheck // MySQL's message (1350)
	}
	if stmt.Query != nil && query.ReadsVariables(stmt.Query) {
		// A view's definition holds no variables (they were stored with
		// the creating session's values) nor parameters.
		return Result{}, fmt.Errorf("View's SELECT contains a variable or parameter") //nolint:staticcheck // MySQL's message (1351)
	}
	if dup := viewDuplicateColumn(stmt); dup != "" {
		return Result{}, fmt.Errorf("Duplicate column name '%s'", dup) //nolint:staticcheck // MySQL's message (1060)
	}
	if stmt.Alter {
		if _, err := db.catalog.GetView(stmt.Name); err != nil {
			return Result{}, fmt.Errorf("table '%s' not found", stmt.Name)
		}
		// The stored text is read back as the view's definition (SHOW
		// CREATE VIEW, reopening): keep it a CREATE statement.
		stmt.RawSQL = alterViewAsCreate(stmt.RawSQL)
	}
	viewQuery, err := applyCreateViewColumnList(stmt)
	if err != nil {
		return Result{}, err
	}
	if db.viewReadsItself(stmt.Name, viewQuery) {
		// As MySQL does: while it is (re)defined the view does not exist.
		// A cycle of views overflowed the Go stack at the first SELECT.
		return Result{}, fmt.Errorf("table '%s' not found", stmt.Name)
	}
	if missing := db.viewMissingTable(viewQuery); missing != "" {
		// MySQL checks a view's tables when it is created (1146); a view
		// over a missing table was stored and failed at every SELECT.
		return Result{}, fmt.Errorf("table '%s' not found", missing)
	}
	if err := db.catalog.CheckAmbiguousColumns(viewQuery); err != nil {
		return Result{}, err // 1052, also over views
	}
	// And its columns (1054): the query runs once with LIMIT 0, which
	// reads no rows but resolves the names; a view naming a column its
	// table lacks was stored and failed at every SELECT.
	// Only over base tables: a view or derived table may name its
	// expression columns differently from MySQL.
	probe := *viewQuery
	probe.Limit = &query.NumberLiteral{Value: 0, Raw: "0"}
	probe.Offset = nil
	if !db.readsBaseTablesOnly(viewQuery) {
		// not checked
	} else if rows, perr := db.query(ctx, "", &probe, nil); perr != nil {
		if strings.Contains(strings.ToLower(perr.Error()), "column") {
			return Result{}, perr
		}
	} else {
		_ = rows.Close()
	}
	if err := db.checkOptionTarget(ctx, stmt, viewQuery); err != nil {
		return Result{}, err
	}
	// `*` is expanded now, as MySQL does (view_star_freeze.go).
	if frozen, text, ok, err := db.freezeViewStars(stmt, viewQuery); err != nil {
		return Result{}, err
	} else if ok {
		viewQuery, stmt.RawSQL = frozen, text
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
		db.noteCreationCharset(ctx, "view:"+stmt.Name)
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
	db.noteCreationCharset(ctx, "view:"+stmt.Name)
	return Result{RowsAffected: 0}, nil
}

// noteCreationCharset records the session's character_set_client and
// collation_connection for the view, trigger or routine of key just
// created (catalog.SetCreationCharset); without a session it forgets
// any the name had, so the object reports the server's defaults.
func (db *DB) noteCreationCharset(ctx context.Context, key string) {
	client, connection := "", ""
	if sess := sessionFrom(ctx); sess != nil {
		if v, ok := sess.variable("@@character_set_client"); ok && v != nil {
			client = fmt.Sprint(v)
		}
		if v, ok := sess.variable("@@collation_connection"); ok && v != nil {
			connection = fmt.Sprint(v)
		}
	}
	db.catalog.SetCreationCharset(key, client, connection)
}

// viewCheckOptionText finds WITH [CASCADED | LOCAL] CHECK OPTION at the
// end of a CREATE VIEW statement.
var viewCheckOptionText = regexp.MustCompile(`(?is)\bWITH\s+((CASCADED|LOCAL)\s+)?CHECK\s+OPTION\s*;?\s*$`)

// viewTemptableText finds ALGORITHM = TEMPTABLE in a CREATE VIEW head.
var viewTemptableText = regexp.MustCompile(`(?i)^[^(]*?\bALGORITHM\s*=\s*TEMPTABLE\b`)

// checkOptionTarget refuses WITH CHECK OPTION on a view that is not
// updatable (1368), as MySQL does. Views over derived tables, which MySQL
// may merge, are left alone.
func (db *DB) checkOptionTarget(ctx context.Context, stmt *query.CreateViewStmt, viewQuery *query.SelectStmt) error {
	if !viewCheckOptionText.MatchString(stmt.RawSQL) || viewQuery == nil {
		return nil
	}
	refs := []*query.TableRef{viewQuery.From}
	for _, j := range viewQuery.Joins {
		if j != nil {
			refs = append(refs, j.Table)
		}
	}
	for _, ref := range refs {
		if ref != nil && ref.Subquery != nil {
			return nil
		}
	}
	if db.catalog.QueryUpdatable(viewQuery, viewTemptableText.MatchString(stmt.RawSQL)) {
		return nil
	}
	return fmt.Errorf("CHECK OPTION on non-updatable view '%s.%s'", schemaName(ctx), stmt.Name) //nolint:staticcheck // MySQL's message (1368)
}

// alterViewLead matches the ALTER keyword that starts an ALTER VIEW
// statement, after any leading comments.
var alterViewLead = regexp.MustCompile(`(?is)^((?:\s|/\*.*?\*/|--[^\n]*\n|#[^\n]*\n)*)ALTER\b`)

// alterViewAsCreate rewrites ALTER VIEW text to the CREATE OR REPLACE VIEW
// it is equivalent to; text it cannot rewrite is dropped, so the catalog
// writes the definition from the parsed query instead.
func alterViewAsCreate(sql string) string {
	if !alterViewLead.MatchString(sql) {
		return ""
	}
	return alterViewLead.ReplaceAllString(sql, "${1}CREATE OR REPLACE")
}

// readsBaseTablesOnly reports whether sel's FROM and JOINs are base tables.
func (db *DB) readsBaseTablesOnly(sel *query.SelectStmt) bool {
	if sel == nil || sel.From == nil {
		return false
	}
	refs := []*query.TableRef{sel.From}
	for _, j := range sel.Joins {
		refs = append(refs, j.Table)
	}
	for _, r := range refs {
		if r == nil || r.Name == "" || r.Subquery != nil || r.SubqueryStmt != nil || r.JoinGroup != nil || r.JSONTable != nil {
			return false
		}
		if _, err := db.catalog.GetTable(r.Name); err != nil {
			return false
		}
	}
	return true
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
		return nil, fmt.Errorf("In definition of view, derived table or common table expression, SELECT list and column names list have different column counts") //nolint:staticcheck // MySQL's message (1353)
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
	names := append([]string{stmt.Name}, stmt.More...)
	// DROP VIEW v1, v2 drops nothing when one is missing (MySQL 8's
	// atomic DDL); a base table named is 1347, a note with IF EXISTS
	// (the views named are still dropped).
	var missing, views []string
	for _, n := range names {
		if _, err := db.catalog.GetView(n); err == nil {
			views = append(views, n)
			continue
		}
		if _, err := db.catalog.GetTable(n); err == nil {
			notView := fmt.Errorf("'%s' is not VIEW", n) //nolint:staticcheck // MySQL's message (1347)
			if !stmt.IfExists {
				return Result{}, notView
			}
			catalog.NoteNote(notView)
			continue
		}
		missing = append(missing, n)
	}
	if len(missing) > 0 && !stmt.IfExists {
		return Result{}, fmt.Errorf("Unknown table '%s'", strings.Join(missing, ",")) //nolint:staticcheck // MySQL's message (1051)
	}
	for _, n := range missing {
		catalog.NoteNote(fmt.Errorf("Unknown table '%s'", n)) //nolint:staticcheck // MySQL's note 1051
	}
	for _, n := range views {
		if err := db.catalog.DropView(n); err != nil && !stmt.IfExists {
			return Result{}, err
		}
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateTrigger executes CREATE TRIGGER
func (db *DB) executeCreateTrigger(ctx context.Context, stmt *query.CreateTriggerStmt) (Result, error) {
	if sess := sessionFrom(ctx); sess != nil {
		// The trigger keeps the session's sql_mode (a copy: stmt may be a
		// cached AST).
		mode := sess.effectiveSQLMode()
		cp := *stmt
		cp.SQLMode = &mode
		stmt = &cp
	}
	// MySQL protocol sessions also refuse a body returning a result set
	// (1415); the embedded API keeps SQLite's SELECT in trigger bodies.
	kind := "PROCEDURE"
	if sess := sessionFrom(ctx); sess != nil && sess.updateSetIsSequential() {
		kind = "TRIGGER"
	}
	if err := query.RoutineDefinitionError(stmt.Body, kind, schemaName(ctx), stmt.Name); err != nil {
		return Result{}, err
	}
	// A temporary table takes no trigger (1361), and a missing table is
	// MySQL's 1146.
	if stmt.Table != "" {
		if sess := sessionFrom(ctx); sess != nil {
			for given, internal := range sess.tempTableNames() {
				if strings.EqualFold(internal, stmt.Table) || strings.EqualFold(given, stmt.Table) {
					return Result{}, fmt.Errorf("Trigger's '%s' is view or temporary table", given) //nolint:staticcheck // MySQL's message (1361)
				}
			}
		}
		if _, isTable := db.catalog.ColumnExists(stmt.Table, ""); !isTable {
			if v, err := db.catalog.GetView(stmt.Table); err != nil || v == nil {
				return Result{}, fmt.Errorf("table '%s' not found: %w", stmt.Table, catalog.ErrTableNotFound)
			}
		}
	}
	// A BEFORE/AFTER trigger needs a base table (1347 for a view, as in
	// MySQL); INSTEAD OF triggers are for views.
	if t := strings.ToUpper(stmt.Time); (t == "BEFORE" || t == "AFTER") && stmt.Table != "" {
		if _, isTable := db.catalog.ColumnExists(stmt.Table, ""); !isTable {
			if v, err := db.catalog.GetView(stmt.Table); err == nil && v != nil {
				return Result{}, fmt.Errorf("'%s.%s' is not BASE TABLE", schemaName(ctx), stmt.Table) //nolint:staticcheck // MySQL's message (1347)
			}
		}
	}
	if err := db.catalog.CreateTriggerSQL(stmt, stmt.RawSQL); err != nil {
		return Result{}, err
	}
	db.noteCreationCharset(ctx, "trg:"+stmt.Name)
	return Result{RowsAffected: 0}, nil
}

// executeDropTrigger executes DROP TRIGGER
func (db *DB) executeDropTrigger(ctx context.Context, stmt *query.DropTriggerStmt) (Result, error) {
	if err := db.catalog.DropTrigger(stmt.Name); err != nil {
		if stmt.IfExists && strings.HasSuffix(err.Error(), " not found") {
			catalog.NoteNote(err) // MySQL's note 1360
			return Result{}, nil
		}
		return Result{}, err
	}
	return Result{RowsAffected: 0}, nil
}

// executeCreateProcedure executes CREATE PROCEDURE
func (db *DB) executeCreateProcedure(ctx context.Context, stmt *query.CreateProcedureStmt) (Result, error) {
	if stmt.Return == nil {
		if err := query.RoutineDefinitionError(stmt.Body, routineKind(stmt), schemaName(ctx), stmt.Name); err != nil {
			return Result{}, err
		}
	}
	if sess := sessionFrom(ctx); sess != nil {
		// The routine keeps the session's sql_mode (a copy: stmt may be a
		// cached AST).
		mode := sess.effectiveSQLMode()
		cp := *stmt
		cp.SQLMode = &mode
		stmt = &cp
	}
	if err := db.catalog.CreateProcedureSQL(stmt, stmt.RawSQL); err != nil {
		if stmt.IfNotExists && strings.HasSuffix(err.Error(), " already exists") {
			catalog.NoteNote(err) // MySQL's note 1304
			return Result{}, nil
		}
		return Result{}, err
	}
	db.noteCreationCharset(ctx, "proc:"+catalog.RoutineKey(stmt.Name, stmt.IsFunction))
	if stmt.IsFunction && query.IsNativeFunction(stmt.Name) {
		catalog.NoteNote(fmt.Errorf("This function '%s' has the same name as a native function", stmt.Name)) //nolint:staticcheck // MySQL's note 1585
	}
	return Result{RowsAffected: 0}, nil
}

func routineKind(stmt *query.CreateProcedureStmt) string {
	if stmt.IsFunction {
		return "FUNCTION"
	}
	return "PROCEDURE"
}

// executeDropProcedure executes DROP PROCEDURE
func (db *DB) executeDropProcedure(ctx context.Context, stmt *query.DropProcedureStmt) (Result, error) {
	if err := db.catalog.DropProcedure(catalog.RoutineKey(stmt.Name, stmt.IsFunction)); err != nil {
		if stmt.IfExists {
			catalog.NoteNote(err) // MySQL's note 1305
			return Result{}, nil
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

// noteFullTextAdded records MySQL's warnings for a FULLTEXT key added to
// an existing table: InnoDB's 124 for its first, 1831 for one repeating
// another's columns.
func (db *DB) noteFullTextAdded(table, name string, first bool) {
	if t, err := db.catalog.GetTable(table); err != nil || t == nil || t.Temporary {
		return
	}
	if first {
		catalog.NoteWarning(catalog.ErrFTSDocIDRebuild)
	}
	db.catalog.NoteDuplicateFullTextIndex(table, name)
}

// executeCreateFTSIndex executes CREATE FULLTEXT INDEX
func (db *DB) executeCreateFTSIndex(ctx context.Context, stmt *query.CreateFTSIndexStmt) (Result, error) {
	first := !db.catalog.HasFullTextIndex(stmt.Table)
	if err := db.catalog.CreateFTSIndex(stmt.Index, stmt.Table, stmt.Columns); err != nil {
		return Result{}, err
	}
	db.noteFullTextAdded(stmt.Table, stmt.Index, first)
	if stmt.Parser != "" {
		if err := db.catalog.SetFullTextOptions(stmt.Index, stmt.Parser, ""); err != nil {
			return Result{}, err
		}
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

// nextAddPrimaryKey returns the index of the ADD PRIMARY KEY after
// actions[i], or -1.
// dropPrimaryKeyFirst moves a DROP PRIMARY KEY written after ADD PRIMARY
// KEY ahead of it: MySQL drops before it adds, so ALTER TABLE t ADD
// PRIMARY KEY (b), DROP PRIMARY KEY replaces the key (it failed with 1068).
func dropPrimaryKeyFirst(actions []*query.AlterTableStmt) []*query.AlterTableStmt {
	add, drop := -1, -1
	for i, a := range actions {
		if a.Action == "ADD_PRIMARY_KEY" && add < 0 {
			add = i
		}
		if a.Action == "DROP_PRIMARY_KEY" && drop < 0 {
			drop = i
		}
	}
	if add < 0 || drop < add {
		return actions
	}
	out := make([]*query.AlterTableStmt, 0, len(actions))
	out = append(out, actions[:add]...)
	out = append(out, actions[drop])
	for i := add; i < len(actions); i++ {
		if i != drop {
			out = append(out, actions[i])
		}
	}
	return out
}

func nextAddPrimaryKey(actions []*query.AlterTableStmt, i int) int {
	for j := i + 1; j < len(actions); j++ {
		if actions[j].Action == "ADD_PRIMARY_KEY" {
			return j
		}
	}
	return -1
}

// replacePrimaryKey runs DROP PRIMARY KEY, ADD PRIMARY KEY (columns) of one
// ALTER TABLE as a single change (Catalog.ReplacePrimaryKey), with the
// hidden folded index of a case-insensitive key replaced too.
func (db *DB) replacePrimaryKey(tableName string, columns, options []string) error {
	if err := db.catalog.ReplacePrimaryKeyOptions(tableName, columns, options); err != nil {
		return err
	}
	if err := db.dropPrimaryKeyFoldIndex(tableName); err != nil {
		return err
	}
	return db.addPrimaryKeyFoldIndex(tableName)
}

// addPrimaryKey gives a table a primary key (ALTER TABLE ADD PRIMARY KEY,
// or a column added or modified with PRIMARY KEY).
func (db *DB) addPrimaryKey(tableName string, columns, options []string) error {
	// A table that has a key refuses another, the same one too (1068, as
	// MySQL; ADD PRIMARY KEY of the existing key was a silent no-op).
	if err := db.catalog.AlterTablePrimaryKeyOptions(tableName, columns, options); err != nil {
		return err
	}
	return db.addPrimaryKeyFoldIndex(tableName)
}

// addPrimaryKeyFoldIndex enforces a case-insensitive primary key with a
// hidden folded index, as CREATE TABLE does; on a duplicate the key is
// dropped again.
func (db *DB) addPrimaryKeyFoldIndex(tableName string) error {
	if pk, folds := db.catalog.PrimaryKeyFolds(tableName); folds {
		idx := &query.CreateIndexStmt{Index: db.newPrimaryKeyFoldIndexName(tableName), Table: tableName, Columns: pk, Unique: true, Hidden: true}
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

// dropPrimaryKeyColumn takes a column ALTER TABLE ... DROP removes out of
// the primary key first, as MySQL does: the key keeps its other columns
// (rows that then collide fail the statement with a duplicate key), and a
// key of that column alone is dropped. The column could not be dropped
// ("cannot drop PRIMARY KEY column"; Laravel migrations of BookStack drop
// an increments() id).
func (db *DB) dropPrimaryKeyColumn(stmt *query.AlterTableStmt) error {
	name := stmt.Column.Name
	if name == "" {
		name = stmt.NewName
	}
	table, err := db.catalog.GetTable(stmt.Table)
	if err != nil || name == "" {
		return nil
	}
	if err := catalog.PartitionColumnInUse(table, name); err != nil {
		return err // 3855 before the key change (MySQL's order)
	}
	var remaining []string
	inKey := false
	for _, pk := range table.PrimaryKey {
		if strings.EqualFold(pk, name) {
			inKey = true
			continue
		}
		remaining = append(remaining, pk)
	}
	if !inKey {
		return nil
	}
	if err := db.dropPrimaryKeyFoldIndex(stmt.Table); err != nil {
		return err
	}
	if err := db.catalog.RemovePrimaryKeyColumn(stmt.Table, name); err != nil {
		return err
	}
	// A case-insensitive key is enforced by a hidden folded index.
	if pk, folds := db.catalog.PrimaryKeyFolds(stmt.Table); folds && len(remaining) > 0 {
		idx := &query.CreateIndexStmt{Index: db.newPrimaryKeyFoldIndexName(stmt.Table), Table: stmt.Table, Columns: pk, Unique: true, Hidden: true}
		if err := db.catalog.CreateIndex(idx); err != nil {
			return fmt.Errorf("duplicate entry for key 'PRIMARY': %w", err)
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
	// The key's own column too: MODIFY id INT PRIMARY KEY of a table keyed
	// by id is 1068 in MySQL.
	return false, fmt.Errorf("multiple primary key defined")
}

// viewMissingTable returns the first table a view definition reads that
// is neither a table nor a view, or "". Qualified names (information_schema)
// are left to the query.
func (db *DB) viewMissingTable(q *query.SelectStmt) string {
	for _, t := range query.TablesReadBy(q) {
		if t == "" || strings.Contains(t, ".") || strings.EqualFold(t, "dual") {
			continue
		}
		if _, err := db.catalog.GetTable(t); err == nil {
			continue
		}
		if v, err := db.catalog.GetView(t); err == nil && v != nil {
			continue
		}
		return t
	}
	return ""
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

// newPrimaryKeyFoldIndexName names the hidden index of table's
// case-insensitive primary key: "<table>__pk_ci", unless a table renamed
// away from this name still has an index of that name (Grafana renames a
// table to <name>_tmp_qwerty and creates <name> again).
func (db *DB) newPrimaryKeyFoldIndexName(table string) string {
	name := table + "__pk_ci"
	for n := 2; db.catalogIndexNameTaken(name); n++ {
		name = table + "_" + strconv.Itoa(n) + "__pk_ci"
	}
	return name
}

// dropPrimaryKeyFoldIndex drops the hidden index of table's
// case-insensitive primary key, if it has one.
func (db *DB) dropPrimaryKeyFoldIndex(table string) error {
	name := db.catalog.PrimaryKeyFoldIndex(table)
	if name == "" {
		return nil
	}
	if err := db.catalog.DropIndex(name); err != nil && !errors.Is(err, catalog.ErrIndexNotFound) {
		return err
	}
	return nil
}

// renumberCopiedChecks gives every CHECK that CREATE TABLE t LIKE src
// copies the name t_chk_1, t_chk_2, ... in the order SHOW CREATE TABLE
// lists src's constraints (by name, ignoring case), as MySQL does:
// constraint names are unique per schema, so named ones are renamed too.
// The copy kept the names of src's named constraints.
func renumberCopiedChecks(create *query.CreateTableStmt, _ string) {
	var names []*string
	for _, col := range create.Columns {
		if col != nil && col.Check != nil && col.CheckName != "" {
			names = append(names, &col.CheckName)
		}
	}
	for i := range create.CheckConstraints {
		if create.CheckConstraints[i].Name != "" {
			names = append(names, &create.CheckConstraints[i].Name)
		}
	}
	sort.SliceStable(names, func(i, j int) bool {
		return strings.ToLower(*names[i]) < strings.ToLower(*names[j])
	})
	for k, name := range names {
		*name = fmt.Sprintf("%s_chk_%d", catalog.GivenTableName(create.Table), k+1)
	}
}

// setOpColumnAllNull reports a set operation whose every branch's i-th
// item is a bare NULL.
func setOpColumnAllNull(st query.Statement, i int) bool {
	switch x := st.(type) {
	case *query.UnionStmt:
		return setOpColumnAllNull(x.Left, i) && setOpColumnAllNull(x.Right, i)
	case *query.SelectStmt:
		if inner := parenthesizedBranch(x); inner != nil {
			return setOpColumnAllNull(inner, i)
		}
		if i >= len(x.Columns) {
			return false
		}
		item := x.Columns[i]
		if a, isAlias := item.(*query.AliasExpr); isAlias {
			item = a.Expr
		}
		_, isNull := item.(*query.NullLiteral)
		return isNull
	}
	return false
}

// renamesView reports a RENAME TABLE one of whose renames starts from a
// view (ALTER TABLE v RENAME stays 1347, as in MySQL).
func (db *DB) renamesView(stmt *query.AlterTableStmt) bool {
	for _, r := range append([]*query.AlterTableStmt{stmt}, stmt.More...) {
		if db.isViewName(r.Table) {
			return true
		}
	}
	return false
}

// isViewName reports a name that is a view, not a table.
func (db *DB) isViewName(name string) bool {
	if _, isTable := db.catalog.ColumnExists(name, ""); isTable {
		return false
	}
	v, err := db.catalog.GetView(name)
	return err == nil && v != nil
}

// executeRenameWithViews runs a RENAME TABLE renaming a view: each rename
// in order, a view's through Catalog.RenameView and a table's as its own
// RENAME TABLE, in the statement's implicit transaction, which undoes the
// renames before a failing one (RENAME TABLE v TO v_old, v_new TO v).
func (db *DB) executeRenameWithViews(ctx context.Context, stmt *query.AlterTableStmt) (Result, error) {
	for _, r := range append([]*query.AlterTableStmt{stmt}, stmt.More...) {
		if db.isViewName(r.Table) {
			if err := db.catalog.RenameView(r.Table, r.NewName); err != nil {
				if errors.Is(err, catalog.ErrTableExists) {
					return Result{}, &tableExistsError{name: r.NewName} // MySQL's 1050
				}
				return Result{}, err
			}
			continue
		}
		single := *r
		single.More = nil
		if _, err := db.executeAlterTable(ctx, &single); err != nil {
			return Result{}, err
		}
	}
	return Result{}, nil
}
