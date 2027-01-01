package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

// validIdentifierName checks a table or column name as MySQL does: 1 to
// 64 characters, no control characters, no trailing space. A quoted name
// may hold any other character (Friendica's tables `arrived-activity`,
// `worker-ipc`); table names exclude '/', '\\' and '.' (MySQL's file
// name rules) and ':', which separates a partitioned table's tree names
// and WAL keys.
func validIdentifierName(name string, table bool) bool {
	if name == "" || !utf8.ValidString(name) || utf8.RuneCountInString(name) > 64 || strings.HasSuffix(name, " ") {
		return false
	}
	for _, r := range name {
		if r < 0x20 || r == 0x7f {
			return false
		}
		if table && (r == '/' || r == '\\' || r == '.' || r == ':') {
			return false
		}
	}
	return true
}

// duplicateCheckNameLocked is MySQL's 3822 for a new table whose CHECK
// names repeat (case ignored) or name another table's CHECK: check
// constraint names are unique in a schema (temporary tables aside).
func (c *Catalog) duplicateCheckNameLocked(t *TableDef) error {
	seen := map[string]bool{}
	for _, cc := range tableChecks(t) {
		key := strings.ToLower(cc.name)
		if seen[key] || (!t.Temporary && c.checkNameTakenLocked(cc.name, t)) {
			return fmt.Errorf("Duplicate check constraint name '%s'.", cc.name) //nolint:staticcheck // MySQL's message (3822)
		}
		seen[key] = true
	}
	return nil
}

// checkNameTakenLocked reports a CHECK named name on a base table other
// than self.
func (c *Catalog) checkNameTakenLocked(name string, self *TableDef) bool {
	for _, other := range c.tables {
		if other == self || other.Temporary || strings.EqualFold(other.Name, self.Name) {
			continue
		}
		for _, cc := range tableChecks(other) {
			if strings.EqualFold(cc.name, name) {
				return true
			}
		}
	}
	return false
}

// identifierLengthError is MySQL's 1059 for a name past 64 characters.
func identifierLengthError(name string) error {
	if utf8.ValidString(name) && utf8.RuneCountInString(name) > 64 {
		return fmt.Errorf("Identifier name '%s' is too long", name) //nolint:staticcheck // MySQL's message (1059)
	}
	return nil
}

// stripQuotes removes surrounding double quotes, backticks, or square brackets from an identifier
func stripQuotes(name string) string {
	if len(name) >= 2 {
		if (name[0] == '"' && name[len(name)-1] == '"') ||
			(name[0] == '`' && name[len(name)-1] == '`') ||
			(name[0] == '[' && name[len(name)-1] == ']') {
			return name[1 : len(name)-1]
		}
	}
	return name
}

// validateTableName validates a table name
func validateTableName(name string) error {
	if name == "" {
		return fmt.Errorf("Incorrect table name ''") //nolint:staticcheck // MySQL's message (1103)
	}
	stripped := stripQuotes(name)
	if err := identifierLengthError(stripped); err != nil {
		return err
	}
	if strings.HasSuffix(stripped, " ") {
		return fmt.Errorf("Incorrect table name '%s'", stripped) //nolint:staticcheck // MySQL's message (1103)
	}
	if !validIdentifierName(stripped, true) {
		return fmt.Errorf("invalid table name %q: must be 1-64 characters without control characters, '/', '\\', '.' or ':'", stripped)
	}
	return nil
}

// validateColumnName validates a column name
func validateColumnName(name string) error {
	if name == "" || strings.HasSuffix(name, " ") {
		// MySQL's 1166: a column name may not be empty or end with a space.
		return fmt.Errorf("Incorrect column name '%s'", name) //nolint:staticcheck // MySQL's message (1166)
	}
	stripped := stripQuotes(name)
	if err := identifierLengthError(stripped); err != nil {
		return err
	}
	if !validIdentifierName(stripped, false) {
		return fmt.Errorf("invalid column name %q: must be 1-64 characters without control characters", stripped)
	}
	return nil
}

// Reserved words are the parser's business (pkg/query/reserved_words.go):
// it refuses an unquoted reserved word and strips the quotes of a quoted
// one, so the catalog cannot tell `text` from text. Its own list refused
// names MySQL allows (MediaWiki's table `text`, columns `end`, `json`).

// isMaxValuePartitionBound reports whether a RANGE partition bound expression is
// the MAXVALUE sentinel (`VALUES LESS THAN (MAXVALUE)`), which the parser emits
// as a bare identifier rather than a numeric literal.
func isMaxValuePartitionBound(expr query.Expression) bool {
	switch e := expr.(type) {
	case *query.Identifier:
		return strings.EqualFold(e.Name, "MAXVALUE")
	case *query.ColumnRef:
		return strings.EqualFold(e.Column, "MAXVALUE")
	}
	return false
}

func (c *Catalog) CreateTable(stmt *query.CreateTableStmt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	// Validate table name
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}

	if _, exists := c.tables[stmt.Table]; exists {
		if stmt.IfNotExists {
			return nil // Table already exists, silently succeed
		}
		return ErrTableExists
	}
	if _, exists := c.foreignTables[stmt.Table]; exists {
		if stmt.IfNotExists {
			return nil
		}
		return ErrTableExists
	}

	var lobTypes map[string]string // lenientLOBType's conversions
	if len(stmt.Columns) > 0 {
		visible := false
		seen := make(map[string]bool, len(stmt.Columns))
		for _, col := range stmt.Columns {
			if !col.Invisible && !col.Hidden {
				visible = true
			}
			// Column names are case-insensitive: (a INT, A INT) or a CREATE
			// TABLE ... SELECT naming two columns alike is MySQL's 1060.
			// Both columns used to be created, one shadowing the other.
			if err := validateColumnName(col.Name); err != nil {
				return err
			}
			if key := strings.ToLower(col.Name); seen[key] {
				return fmt.Errorf("column %s already exists in table %s", col.Name, stmt.Table)
			} else {
				seen[key] = true
			}
			if lob, ok := lenientLOBType(col, stmt.Collation); ok {
				converted := *col
				converted.SQLType = lob
				col = &converted
				if lobTypes == nil {
					lobTypes = map[string]string{}
				}
				lobTypes[strings.ToLower(col.Name)] = lob
			}
			if err := validateDeclaredTypeIn(col, stmt.Collation, c.defaultCollation); err != nil {
				return err
			}
		}
		if !visible {
			return fmt.Errorf("A table must have at least one visible column.") //nolint:staticcheck // MySQL's message (4028)
		}
	}
	// Create new B+Tree for the table's data
	tree, err := btree.NewBTree(c.pool)
	if err != nil {
		return err
	}

	tableDef := &TableDef{
		Name:        stmt.Table,
		Type:        "table",
		Columns:     make([]ColumnDef, len(stmt.Columns)),
		CreatedAt:   time.Now().UnixNano(),
		RootPageID:  tree.RootPageID(),
		ForeignKeys: make([]ForeignKeyDef, len(stmt.ForeignKeys)),
		Checks:      make([]CheckDef, len(stmt.CheckConstraints)),
		Temporary:   stmt.Temporary,
		Collation:   stmt.Collation,
		Comment:     stmt.Comment,
		RowFormat:   stmt.RowFormat,
		Options:     setTableOptions(nil, stmt.Options),
	}
	if tableDef.Collation == "" {
		tableDef.Collation = c.defaultCollation
	}

	// Handle partitioning if specified
	if stmt.Partition != nil {
		if updateSetSequential() && len(stmt.ForeignKeys) > 0 {
			return errForeignKeyPartitioned
		}
		if err := partitionColumnsError(stmt.Partition, createTablePartitionTarget(stmt)); err != nil {
			return err
		}
		partitionInfo, err := c.partitionInfoFor(stmt.Partition)
		if err != nil {
			return err
		}
		tableDef.Partition = partitionInfo

		// Create partition trees immediately, with their roots recorded in
		// the table definition, so an INSERT never has to create one (it holds
		// only the read lock; see getInsertTargetTree).
		for i := range partitionInfo.Partitions {
			pd := &partitionInfo.Partitions[i]
			partTreeName := stmt.Table + ":" + pd.Name
			partTree, err := btree.NewBTree(c.pool)
			if err != nil {
				return fmt.Errorf("failed to create partition tree for %s: %w", partTreeName, err)
			}
			pd.RootPageID = partTree.RootPageID()
			c.tableTrees[partTreeName] = partTree
		}
	}

	for i, col := range stmt.Columns {
		colDefault := columnDefault(stmt.Columns[i])
		tableDef.Columns[i] = ColumnDef{
			Name:              col.Name,
			Type:              tokenTypeToColumnType(col.Type),
			SQLType:           lobTypeOr(lobTypes, col),
			NotNull:           col.NotNull,
			Unique:            col.Unique,
			PrimaryKey:        col.PrimaryKey,
			AutoIncrement:     col.AutoIncrement,
			Default:           exprToSQL(colDefault),
			DefaultIsExpr:     stmt.Columns[i].DefaultParenthesized,
			CheckStr:          exprToSQL(col.Check),
			CheckName:         col.CheckName,
			Check:             col.Check,
			defaultExpr:       colDefault,
			OnUpdate:          exprToSQL(col.OnUpdate),
			onUpdateExpr:      col.OnUpdate,
			Collation:         col.Collation,
			ExplicitCollation: col.Collation != "",
			Comment:           col.Comment,
			Dimensions:        col.Dimensions,
			Invisible:         col.Invisible || col.Hidden,
			Hidden:            col.Hidden,
			SRID:              col.SRID,
		}
		if col.Hidden {
			tableDef.Columns[i].Type = hiddenColumnType
		}
		tableDef.Columns[i].GeneratedKind = generatedKind(col)
		if col.Generated != nil {
			if err := c.generatedColumnAllowed(col.Name, col.Generated); err != nil {
				return err // AS (RAND()): MySQL's 3763 and friends
			}
		}
		if tableDef.Columns[i].Generated, tableDef.Columns[i].generatedExpr, err = generatedColumnSQL(col); err != nil {
			return err
		}
		if err := c.defaultExprAllowed(&tableDef.Columns[i]); err != nil {
			return err
		}
		if err := validateColumnDefault(&tableDef.Columns[i]); err != nil {
			return err
		}
		if col.PrimaryKey {
			tableDef.PrimaryKey = append(tableDef.PrimaryKey, col.Name)
			tableDef.Columns[i].NotNull = true // PRIMARY KEY implies NOT NULL
		}
	}
	applyTableCollation(tableDef)
	c.noteCollation(tableDef.Columns)

	// Handle table-level PRIMARY KEY (for composite PK).
	// Dedupe: a column may appear in both col.PrimaryKey and stmt.PrimaryKey
	// when ASTs are constructed by hand (and harmlessly in some parser
	// edge cases). Without dedup, ["id"] + ["id"] becomes a bogus composite.
	if err := duplicateKeyPart(stmt.PrimaryKey); err != nil {
		return err
	}
	if len(stmt.PrimaryKey) > 0 {
		if len(tableDef.PrimaryKey) == 0 {
			tableDef.PrimaryKeyOptions = stmt.PrimaryKeyOptions
		}
		seen := make(map[string]bool, len(tableDef.PrimaryKey))
		for _, pk := range tableDef.PrimaryKey {
			seen[toLowerFast(pk)] = true
		}
		for _, pkCol := range stmt.PrimaryKey {
			found := false
			for _, col := range tableDef.Columns {
				if strings.EqualFold(col.Name, pkCol) {
					pkCol = col.Name // the declared spelling, as MySQL lists key parts
					found = true
					break
				}
			}
			if !found && !query.IsFunctionalKeyPart(pkCol) {
				return fmt.Errorf("Key column '%s' doesn't exist in table", pkCol) //nolint:staticcheck // MySQL's message (1072)
			}
			if !seen[toLowerFast(pkCol)] {
				tableDef.PrimaryKey = append(tableDef.PrimaryKey, pkCol)
				seen[toLowerFast(pkCol)] = true
			}
			// Mark the column as PK/NOT NULL regardless of whether it was a
			// dup, so the column flag stays in sync with the PK list.
			for i, col := range tableDef.Columns {
				if strings.EqualFold(col.Name, pkCol) {
					tableDef.Columns[i].NotNull = true
					tableDef.Columns[i].PrimaryKey = true
					break
				}
			}
		}
	}

	if err := virtualPrimaryKeyColumn(tableDef, tableDef.PrimaryKey); err != nil {
		return err
	}

	// Build column index cache before validating constraints that resolve column names.
	tableDef.buildColumnIndexCache()

	// Copy and validate foreign key definitions
	for i, fk := range stmt.ForeignKeys {
		// A parent that does not exist yet is accepted only with
		// FOREIGN_KEY_CHECKS=0 (dumps create tables in any order), as in
		// MySQL; otherwise it is 1824.
		normalizedFK, err := c.validateForeignKeyDefLocked(tableDef, fk, c.foreignKeyChecksOff(), foreignKeyName(tableDef, ForeignKeyDef{}, i))
		if err != nil {
			return err
		}
		tableDef.ForeignKeys[i] = normalizedFK
	}
	if err := lobKeyPartError(tableDef, tableDef.PrimaryKey, tableDef.PrimaryKeyOptions); err != nil {
		return err // PRIMARY KEY (t) of a TEXT column (1170)
	}
	for _, idx := range stmt.Indexes {
		// MySQL prepares the keys before the foreign keys: a bad prefix
		// length (1089) is reported before a type mismatch (3780).
		if _, err := keyPartOptions(tableDef, idx.Columns, idx.ColumnOptions); err != nil {
			return err
		}
	}
	if err := c.createdTableForeignKeyTypesLocked(tableDef); err != nil {
		return err
	}
	for i, check := range stmt.CheckConstraints {
		tableDef.Checks[i] = CheckDef{
			Name:        check.Name,
			CheckStr:    exprToSQL(check.Expr),
			Check:       check.Expr,
			NotEnforced: check.NotEnforced,
		}
	}
	nameChecksInDefinitionOrder(tableDef, stmt)
	if err := c.duplicateCheckNameLocked(tableDef); err != nil {
		return err
	}
	if err := c.checkTableExpressionsAllowed(tableDef); err != nil {
		return err // CHECK (d < NOW()): MySQL's 3814 and friends
	}
	for _, col := range stmt.Columns {
		if col.Generated != nil {
			if bad := unknownColumnIn(col.Generated, tableDef.Columns); bad != "" {
				return unknownGeneratedColumnError(bad)
			}
		}
	}
	if err := generatedColumnOrderError(tableDef.Columns); err != nil {
		return err
	}
	if err := generatedAutoIncrementError(tableDef); err != nil {
		return err
	}

	c.tables[stmt.Table] = tableDef
	c.tableTrees[stmt.Table] = tree // Store the tree for data operations
	c.resetTupleCounts(stmt.Table)
	c.noteTableDefinition(stmt.Table)

	// Store table definition in catalog tree before exposing the create as
	// successful. If persistence fails, remove in-memory metadata so callers
	// do not observe a table that failed CREATE.
	if err := c.storeTableDef(tableDef); err != nil {
		delete(c.tables, stmt.Table)
		delete(c.tableTrees, stmt.Table)
		for treeName := range c.tableTrees {
			if strings.HasPrefix(treeName, stmt.Table+":") {
				delete(c.tableTrees, treeName)
			}
		}
		return err
	}

	// Record DDL undo entry for transaction rollback after persistence
	// succeeds. A temporary table is not undone (MySQL keeps it across a
	// ROLLBACK, and the undo failed on its unpersisted definition).
	if c.isCurrentTxnActive() && !tableDef.Temporary {
		c.appendUndoEntry(undoEntry{
			action:    undoCreateTable,
			tableName: stmt.Table,
		})
	}

	return nil
}

// resetTupleCounts forgets the dead and live tuple counts kept under a
// table's name (and its partitions'): they are keyed by name and survived
// DROP TABLE, so a table created again under the name started with the
// old table's dead tuples, and information_schema's TABLE_ROWS (rows less
// dead tuples) came out short (3 for 4 rows).
func (c *Catalog) resetTupleCounts(table string) {
	c.vacuumMu.Lock()
	defer c.vacuumMu.Unlock()
	for _, m := range []map[string]int64{c.deadTuples, c.liveTuples} {
		delete(m, table)
		for name := range m {
			if strings.HasPrefix(name, table+":") {
				delete(m, name)
			}
		}
	}
}

func (c *Catalog) CreateCollection(stmt *query.CreateCollectionStmt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	if err := validateTableName(stmt.Name); err != nil {
		return err
	}
	if _, exists := c.tables[stmt.Name]; exists {
		if stmt.IfNotExists {
			return nil
		}
		return ErrTableExists
	}
	if _, exists := c.foreignTables[stmt.Name]; exists {
		if stmt.IfNotExists {
			return nil
		}
		return ErrTableExists
	}

	tree, err := btree.NewBTree(c.pool)
	if err != nil {
		return err
	}
	tableDef := &TableDef{
		Name:       stmt.Name,
		Type:       "collection",
		Columns:    []ColumnDef{},
		CreatedAt:  time.Now().UnixNano(),
		RootPageID: tree.RootPageID(),
	}
	c.tables[stmt.Name] = tableDef
	c.tableTrees[stmt.Name] = tree
	c.resetTupleCounts(stmt.Name)
	if err := c.storeTableDef(tableDef); err != nil {
		delete(c.tables, stmt.Name)
		delete(c.tableTrees, stmt.Name)
		return err
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:    undoCreateTable,
			tableName: stmt.Name,
		})
	}
	return nil
}

func (c *Catalog) DropCollection(stmt *query.DropCollectionStmt) error {
	c.mu.RLock()
	tableDef, exists := c.tables[stmt.Name]
	c.mu.RUnlock()
	if !exists {
		if stmt.IfExists {
			return nil
		}
		return ErrTableNotFound
	}
	if tableDef.Type != "collection" {
		return fmt.Errorf("%s is not a collection", stmt.Name)
	}
	return c.DropTable(&query.DropTableStmt{Table: stmt.Name, IfExists: stmt.IfExists})
}

// Temporary definitions never enter the catalog tree. Mirror storeTableDef
// when dropping, renaming or unwinding a partially created table.
func (c *Catalog) deleteTableDef(name string, table *TableDef) error {
	if table.Temporary {
		return nil
	}
	return c.deleteCatalogDef("tbl:" + name)
}

func (c *Catalog) storeTableDef(table *TableDef) error {
	if table.Temporary {
		return nil
	}
	key := []byte("tbl:" + table.Name)
	data, err := json.Marshal(table)
	if err != nil {
		return err
	}

	if c.tree != nil {
		return c.tree.Put(key, data)
	}
	return nil
}

func cloneForeignKeys(fks []ForeignKeyDef) []ForeignKeyDef {
	if len(fks) == 0 {
		return nil
	}
	out := make([]ForeignKeyDef, len(fks))
	copy(out, fks)
	for i := range out {
		out[i].Columns = append([]string(nil), fks[i].Columns...)
		out[i].ReferencedColumns = append([]string(nil), fks[i].ReferencedColumns...)
	}
	return out
}

func queryForeignKeyToCatalog(fk *query.ForeignKeyDef) ForeignKeyDef {
	if fk == nil {
		return ForeignKeyDef{}
	}
	return ForeignKeyDef{
		Name:              fk.Name,
		IndexName:         fk.IndexName,
		Columns:           append([]string(nil), fk.Columns...),
		ReferencedTable:   fk.ReferencedTable,
		ReferencedColumns: append([]string(nil), fk.ReferencedColumns...),
		OnDelete:          fk.OnDelete,
		OnUpdate:          fk.OnUpdate,
	}
}

// unnamed is the name MySQL's errors give an unnamed key (t_ibfk_N, N
// counting the table's unnamed keys).
func (c *Catalog) validateForeignKeyDefLocked(table *TableDef, fk *query.ForeignKeyDef, allowUnresolvedReference bool, unnamed string) (ForeignKeyDef, error) {
	if fk == nil {
		return ForeignKeyDef{}, fmt.Errorf("missing FOREIGN KEY definition")
	}
	if len(fk.Columns) == 0 {
		return ForeignKeyDef{}, fmt.Errorf("foreign key must include at least one column")
	}
	if fk.ReferencedTable == "" {
		return ForeignKeyDef{}, fmt.Errorf("foreign key referenced table is required")
	}
	seenLocal := make(map[string]struct{}, len(fk.Columns))
	for _, col := range fk.Columns {
		if _, exists := seenLocal[strings.ToLower(col)]; exists {
			return ForeignKeyDef{}, fmt.Errorf("duplicate foreign key column '%s'", col)
		}
		seenLocal[strings.ToLower(col)] = struct{}{}
		if table.GetColumnIndex(col) < 0 {
			return ForeignKeyDef{}, fmt.Errorf("foreign key column '%s' not found in table '%s'", col, table.Name)
		}
	}

	refTable := table
	if !strings.EqualFold(fk.ReferencedTable, table.Name) {
		var err error
		refTable, err = c.getTableLocked(fk.ReferencedTable)
		if err != nil {
			if allowUnresolvedReference {
				if len(fk.ReferencedColumns) > 0 && len(fk.ReferencedColumns) != len(fk.Columns) {
					return ForeignKeyDef{}, fmt.Errorf("foreign key column count mismatch: %d referencing columns, %d referenced columns", len(fk.Columns), len(fk.ReferencedColumns))
				}
				return queryForeignKeyToCatalog(fk), nil
			}
			return ForeignKeyDef{}, fmt.Errorf("Failed to open the referenced table '%s'", fk.ReferencedTable) //nolint:staticcheck // MySQL's message (1824)
		}
	}
	if updateSetSequential() && (table.Partition != nil || refTable.Partition != nil) {
		return ForeignKeyDef{}, errForeignKeyPartitioned // before the column checks, as MySQL
	}
	refColumns := append([]string(nil), fk.ReferencedColumns...)
	if len(refColumns) == 0 {
		refColumns = append([]string(nil), refTable.PrimaryKey...)
		if len(refColumns) == 0 {
			return ForeignKeyDef{}, fmt.Errorf("foreign key referenced columns omitted but table '%s' has no PRIMARY KEY", fk.ReferencedTable)
		}
	}
	if len(refColumns) != len(fk.Columns) {
		return ForeignKeyDef{}, fmt.Errorf("foreign key column count mismatch: %d referencing columns, %d referenced columns", len(fk.Columns), len(refColumns))
	}
	seenRef := make(map[string]struct{}, len(refColumns))
	for _, col := range refColumns {
		if _, exists := seenRef[strings.ToLower(col)]; exists {
			return ForeignKeyDef{}, fmt.Errorf("duplicate foreign key referenced column '%s'", col)
		}
		seenRef[strings.ToLower(col)] = struct{}{}
		if refTable.GetColumnIndex(col) < 0 {
			return ForeignKeyDef{}, fmt.Errorf("foreign key referenced column '%s' not found in table '%s'", col, fk.ReferencedTable)
		}
	}
	if !c.hasUniqueKeyForColumnsLocked(refTable, refColumns) {
		name := fk.Name
		if name == "" {
			name = unnamed
		}
		return ForeignKeyDef{}, fmt.Errorf("Failed to add the foreign key constraint. Missing unique key for constraint '%s' in the referenced table '%s'", name, refTable.Name) //nolint:staticcheck // MySQL's message (6125)
	}

	out := queryForeignKeyToCatalog(fk)
	out.Columns = append([]string(nil), fk.Columns...)
	out.ReferencedColumns = refColumns
	return out, nil
}

// hasUniqueKeyForColumnsLocked reports whether refTable has a PRIMARY KEY or
// UNIQUE constraint whose columns match refColumns in exact order (MySQL 8.4
// restrict_fk_on_non_standard_key = ON, error 6125).
func (c *Catalog) hasUniqueKeyForColumnsLocked(refTable *TableDef, refColumns []string) bool {
	return primaryKeyCovers(refTable, refColumns) && len(refTable.PrimaryKey) == len(refColumns) ||
		c.hasSecondaryUniqueKeyLocked(refTable, refColumns, nil)
}

// hasSecondaryUniqueKeyLocked ignores the index being dropped, if any.
func (c *Catalog) hasSecondaryUniqueKeyLocked(refTable *TableDef, refColumns []string, dropping *IndexDef) bool {
	if len(refColumns) == 1 {
		if idx := refTable.GetColumnIndex(refColumns[0]); idx >= 0 {
			col := refTable.Columns[idx]
			// PrimaryKey is set on every member of a composite key.
			if col.Unique {
				return true
			}
		}
	}
	for _, idx := range c.indexes {
		if idx == nil || idx == dropping || !idx.Unique || !strings.EqualFold(idx.TableName, refTable.Name) {
			continue
		}
		// Hidden collation indexes implement the primary key, not an
		// independent unique constraint on the full column.
		if !idx.Hidden && !idx.prefixKeyed() && sameColumnList(idx.Columns, refColumns) {
			return true
		}
	}
	return false
}

// nextForeignKeyName is MySQL's name for an unnamed foreign key added to t:
// t_ibfk_N with N one past the largest such number in use, and past floor
// (the largest when the statement began, `ForeignKeyNameFloor`).
func nextForeignKeyName(t *TableDef, floor int) string {
	return fmt.Sprintf("%s_ibfk_%d", t.Name, max(largestForeignKeyNumber(t), floor)+1)
}

func largestForeignKeyNumber(t *TableDef) int {
	prefix := strings.ToLower(t.Name) + "_ibfk_"
	largest := 0
	for i, fk := range t.ForeignKeys {
		name := strings.ToLower(foreignKeyName(t, fk, i))
		if n, err := strconv.Atoi(strings.TrimPrefix(name, prefix)); err == nil && strings.HasPrefix(name, prefix) && n > largest {
			largest = n
		}
	}
	return largest
}

type foreignKeyNameFloorKey struct{}

// ForeignKeyNameFloor is the largest N of table's t_ibfk_N foreign keys.
// An ALTER TABLE that drops one and adds an unnamed key names the new one
// past it, as MySQL numbers it against the table before the statement:
// pass it to AlterTableAddForeignKeyConstraint with WithForeignKeyNameFloor.
func (c *Catalog) ForeignKeyNameFloor(table string) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return 0
	}
	return largestForeignKeyNumber(t)
}

// WithForeignKeyNameFloor binds ForeignKeyNameFloor's value to ctx.
func WithForeignKeyNameFloor(ctx context.Context, floor int) context.Context {
	return context.WithValue(ctx, foreignKeyNameFloorKey{}, floor)
}

func (c *Catalog) AlterTableAddForeignKeyConstraint(ctx context.Context, stmt *query.AlterTableStmt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return err
	}
	if stmt.ForeignKey == nil {
		return fmt.Errorf("missing FOREIGN KEY definition")
	}
	name := stmt.ConstraintName
	generated := name == ""
	if generated {
		floor, _ := ctx.Value(foreignKeyNameFloorKey{}).(int)
		name = nextForeignKeyName(table, floor)
	}
	for i, existing := range table.ForeignKeys {
		if strings.EqualFold(foreignKeyName(table, existing, i), name) {
			return fmt.Errorf("Duplicate foreign key constraint name '%s'", name) //nolint:staticcheck // MySQL's message (1826)
		}
	}
	normalizedFK, err := c.validateForeignKeyDefLocked(table, stmt.ForeignKey, c.foreignKeyChecksOff(), name)
	if err != nil {
		return err
	}
	normalizedFK.Name = name
	normalizedFK.NameGenerated = generated
	if err := foreignKeySetNullError(table, normalizedFK, name); err != nil {
		return err
	}
	if err := storedGeneratedForeignKeyError(table, normalizedFK); err != nil {
		return err
	}
	if err := foreignKeyTypesError(table, normalizedFK, name, c.foreignKeyParentLocked(table, normalizedFK)); err != nil {
		return err
	}

	oldFKs := cloneForeignKeys(table.ForeignKeys)
	table.ForeignKeys = append(table.ForeignKeys, normalizedFK)
	if err := NewForeignKeyEnforcer(c).CheckForeignKeyConstraints(ctx, stmt.Table); err != nil {
		table.ForeignKeys = oldFKs
		return err
	}
	if err := c.storeTableDef(table); err != nil {
		table.ForeignKeys = oldFKs
		return err
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:         undoAlterForeignKeys,
			tableName:      stmt.Table,
			oldForeignKeys: oldFKs,
		})
	}
	return nil
}

func (c *Catalog) AlterTableAddCheckConstraint(stmt *query.AlterTableStmt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	table, err := c.getTableLocked(stmt.Table)
	if err != nil {
		return err
	}
	if stmt.ConstraintCheck == nil {
		return fmt.Errorf("missing CHECK constraint expression")
	}
	checkName := stmt.ConstraintName
	if checkName == "" {
		// An unnamed ADD CHECK gets MySQL's next generated name, t_chk_N
		// past the highest N in use (it was refused): the generated
		// names of the other checks are fixed first, so a gap a dropped
		// check left is not reused.
		freezeCheckNames(table)
		prefix := strings.ToLower(checkTableName(table)) + "_chk_"
		highest := 0
		for _, cc := range tableChecks(table) {
			if rest, ok := strings.CutPrefix(strings.ToLower(cc.name), prefix); ok {
				if n, err := strconv.Atoi(rest); err == nil && n > highest {
					highest = n
				}
			}
		}
		checkName = fmt.Sprintf("%s_chk_%d", checkTableName(table), highest+1)
	}
	for _, existing := range table.Checks {
		if stmt.ConstraintName != "" && strings.EqualFold(existing.Name, stmt.ConstraintName) {
			return fmt.Errorf("Duplicate check constraint name '%s'.", stmt.ConstraintName) //nolint:staticcheck // MySQL's message (3822)
		}
	}
	if stmt.ConstraintName != "" && !table.Temporary {
		if other := c.checkNameTakenLocked(stmt.ConstraintName, table); other {
			return fmt.Errorf("Duplicate check constraint name '%s'.", stmt.ConstraintName) //nolint:staticcheck // MySQL's message (3822)
		}
	}
	if err := c.checkConstraintAllowed(checkName, stmt.ConstraintCheck); err != nil {
		return err
	}
	if bad := unknownColumnIn(stmt.ConstraintCheck, table.Columns); bad != "" {
		return fmt.Errorf("Unknown column '%s' in 'check constraint %s expression'", bad, checkName) //nolint:staticcheck // MySQL's message (1054)
	}
	if err := checkAutoIncrementReference(checkName, stmt.ConstraintCheck, table.Columns); err != nil {
		return err
	}
	if err := storableExprText(exprToSQL(stmt.ConstraintCheck), table.Columns); err != nil {
		return err
	}

	oldChecks := cloneCheckDefs(table.Checks)
	table.Checks = append(table.Checks, CheckDef{
		Name:        checkName,
		CheckStr:    exprToSQL(stmt.ConstraintCheck),
		Check:       stmt.ConstraintCheck,
		NotEnforced: stmt.ConstraintNotEnforced,
	})
	if err := c.validateCheckConstraintsLocked(table, !stmt.ConstraintNotEnforced); err != nil {
		table.Checks = oldChecks
		return err
	}
	if err := c.storeTableDef(table); err != nil {
		table.Checks = oldChecks
		return err
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:    undoAlterChecks,
			tableName: stmt.Table,
			oldChecks: oldChecks,
		})
	}
	return nil
}

// validateCheckConstraintsLocked checks table's rows against its CHECK
// constraints. With copies (an enforced ADD CHECK or ALTER CHECK ...
// ENFORCED, which MySQL runs by copying the table) a strict session's
// copy also refuses the zero dates each row holds, row by row before its
// checks (copiedZeroDateError).
func (c *Catalog) validateCheckConstraintsLocked(table *TableDef, copies bool) error {
	if lenient, _ := lenientWrite(); lenient {
		copies = false // kept with warnings: the copy is not made here
	}
	rowNum := 0
	// Every partition tree of a partitioned table (its own tree holds no
	// rows: ADD CHECK accepted rows violating it).
	tree, ok := c.rowStoreLocked(table)
	if ok && tree != nil {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return err
		}
		defer iter.Close()
		for iter.HasNext() {
			_, value, err := iter.Next()
			if err != nil {
				return err
			}
			// CHECK constraints validate LIVE rows only: deletes are soft
			// (MVCC tombstones stay in the tree), and a previously-deleted
			// row that violates the new CHECK must not block the ALTER.
			// Mirrors the pending-write pass below.
			row, live, err := decodeLiveRow(value, len(table.Columns))
			if err != nil {
				return err
			}
			if !live {
				continue
			}
			rowNum++
			if copies {
				if _, err := copiedZeroDateError(table, row, 0, len(row), -1, rowNum); err != nil {
					return err
				}
			}
			// A stored value is not written again: the check its type
			// implies (an ENUM's error value '') is skipped, as MySQL
			// copies it (checkRowConstraintsFrom with the row as old).
			if err := c.checkRowConstraintsFrom(table, row, row, nil); err != nil {
				return err
			}
		}
	}
	if ts := c.getCurrentTxn(); ts != nil {
		for _, treeName := range table.getPartitionTreeNames() {
			pending := ts.getPendingWriteMap()[treeName]
			if pending.size() == 0 {
				continue
			}
			for _, pw := range pending.all() {
				pendingRow, live, err := decodeLiveRow(pw.Value, len(table.Columns))
				if err != nil {
					return err
				}
				if !live {
					continue
				}
				if err := c.checkRowConstraintsFrom(table, pendingRow, pendingRow, nil); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// DropCheckConstraint targets only CHECK constraints. A foreign key may
// have the same name and must survive an explicit DROP CHECK.
func (c *Catalog) DropCheckConstraint(tableName, name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	table, err := c.getTableLocked(tableName)
	if err != nil {
		return err
	}
	if err := c.dropCheckLocked(table, name); err != ErrIndexNotFound {
		return err
	}
	return errCheckNotFound(name)
}

func (c *Catalog) dropCheckLocked(table *TableDef, constraintName string) error {
	// CHECK constraints are known by the names SHOW CREATE TABLE and
	// information_schema give them (t_chk_N for unnamed ones, tableChecks);
	// DROP CHECK t_chk_1 found none of them. The remaining ones keep their
	// names, as in MySQL, where the names are fixed when the constraint is
	// created; a column-level check is detached from its column first.
	oldChecks, oldColumns := cloneCheckDefs(table.Checks), columnChecksOf(table)
	if target, ok, err := findTableCheck(table, constraintName); err != nil || ok {
		if err == nil {
			table.Checks = append(table.Checks[:target], table.Checks[target+1:]...)
			err = c.storeTableDef(table)
		}
		if err != nil {
			table.Checks = oldChecks
			restoreColumnChecks(table, oldColumns)
			return err
		}
		if c.isCurrentTxnActive() {
			c.appendUndoEntry(undoEntry{
				action:          undoAlterChecks,
				tableName:       table.Name,
				oldChecks:       oldChecks,
				oldColumnChecks: oldColumns,
			})
		}
		return nil
	}
	return ErrIndexNotFound
}

func (c *Catalog) DropTableConstraint(tableName, constraintName string) error {
	defer c.lockDDLExclusive()()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	table, err := c.getTableLocked(tableName)
	if err != nil {
		return err
	}
	for i, fk := range table.ForeignKeys {
		// An unnamed foreign key is known by the name information_schema
		// and SHOW CREATE TABLE give it (t_ibfk_N; Sequelize and other
		// migration tools drop keys by it). The names are kept, so the
		// remaining keys do not get renamed by the removal.
		if strings.EqualFold(fk.Name, constraintName) || (fk.Name == "" && strings.EqualFold(foreignKeyName(table, fk, i), constraintName)) {
			oldFKs := cloneForeignKeys(table.ForeignKeys)
			names := make([]string, len(table.ForeignKeys))
			for j := range table.ForeignKeys {
				names[j] = foreignKeyName(table, table.ForeignKeys[j], j)
			}
			for j := range table.ForeignKeys {
				if table.ForeignKeys[j].Name == "" {
					table.ForeignKeys[j].Name = names[j] // numbered before any is set
					table.ForeignKeys[j].NameGenerated = true
				}
			}
			table.ForeignKeys = append(table.ForeignKeys[:i], table.ForeignKeys[i+1:]...)
			if err := c.storeTableDef(table); err != nil {
				table.ForeignKeys = oldFKs
				return err
			}
			if c.isCurrentTxnActive() {
				c.appendUndoEntry(undoEntry{
					action:         undoAlterForeignKeys,
					tableName:      tableName,
					oldForeignKeys: oldFKs,
				})
			}
			return nil
		}
	}
	if err := c.dropCheckLocked(table, constraintName); err != ErrIndexNotFound {
		return err
	}

	// The catalog name can be prefixed when another table already
	// uses the SQL name. Prefer the visible name on this table.
	for name, idx := range c.indexes {
		if idx.TableName == tableName && !idx.Hidden && strings.EqualFold(idx.DisplayName(), constraintName) {
			return c.dropUniqueConstraintLocked(name)
		}
	}
	// Preserve direct callers that supply a catalog name.
	if idx := c.indexes[constraintName]; idx != nil && idx.TableName == tableName && !idx.Hidden {
		return c.dropUniqueConstraintLocked(constraintName)
	}
	return ErrIndexNotFound
}

func (c *Catalog) DropTable(stmt *query.DropTableStmt) (err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer func() {
		if err == nil {
			err = c.dropTriggersOnLocked(stmt.Table)
		}
	}()
	if _, exists := c.tables[stmt.Table]; !exists {
		if _, fexists := c.foreignTables[stmt.Table]; !fexists {
			if !stmt.IfExists {
				return ErrTableNotFound
			}
			if !strings.HasPrefix(stmt.Table, "__tmp") {
				noteNote(fmt.Errorf("Unknown table '%s'", stmt.Table)) //nolint:staticcheck // MySQL's note 1051
			}
		}
	}

	if err := c.ensureTableNotReferencedByForeignKeyLocked(stmt.Table); err != nil {
		return err
	}

	// Drop foreign table if present
	if ft, fexists := c.foreignTables[stmt.Table]; fexists {
		if err := c.deleteCatalogDef("ft:" + stmt.Table); err != nil {
			return fmt.Errorf("failed to delete foreign table metadata %s: %w", stmt.Table, err)
		}
		if c.isCurrentTxnActive() {
			c.appendUndoEntry(undoEntry{
				action:           undoDropForeignTable,
				foreignTableName: stmt.Table,
				foreignTableDef:  cloneForeignTableDef(ft),
			})
		}
		delete(c.foreignTables, stmt.Table)
		return nil
	}

	// Check if table actually exists before trying to delete
	tableDef, exists := c.tables[stmt.Table]
	tableIndexes := make(map[string]*IndexDef)
	tableIdxTrees := make(map[string]btree.TreeStore)
	// A partitioned table's rows live in its partitions' trees, which
	// leave the catalog with it (they stayed in tableTrees until a
	// restart: flushed by every checkpoint, scanned by VACUUM, their
	// pages never freed).
	var partTrees map[string]btree.TreeStore
	if exists && tableDef.Partition != nil {
		partTrees = make(map[string]btree.TreeStore)
		for _, name := range tableDef.getPartitionTreeNames() {
			if tree := c.tableTrees[name]; tree != nil && name != stmt.Table {
				partTrees[name] = tree
			}
		}
	}
	var tableRLSPolicies []*security.Policy
	tableRLSWasEnabled := false
	if exists {
		for idxName, idxDef := range c.indexes {
			if idxDef.TableName == stmt.Table {
				tableIndexes[idxName] = idxDef
				if tree, ok := c.indexTrees[idxName]; ok {
					tableIdxTrees[idxName] = tree
				}
			}
		}
		if c.enableRLS && c.rlsManager != nil {
			tableRLSWasEnabled = c.rlsManager.IsEnabled(stmt.Table)
			tableRLSPolicies = c.rlsManager.GetTablePolicies(stmt.Table)
		}
		var deletedIndexes []string
		for idxName, idxDef := range tableIndexes {
			if idxDef.Temporary {
				continue
			}
			if err := c.deleteCatalogDef("idx:" + idxName); err != nil {
				return fmt.Errorf("failed to delete index metadata %s for dropped table %s: %w", idxName, stmt.Table, err)
			}
			deletedIndexes = append(deletedIndexes, idxName)
		}
		for _, policy := range tableRLSPolicies {
			key := "rlsp:" + strings.ToLower(policy.TableName) + ":" + strings.ToLower(policy.Name)
			if err := c.deleteCatalogDef(key); err != nil {
				for _, idxName := range deletedIndexes {
					if restoreErr := c.storeIndexDef(tableIndexes[idxName]); restoreErr != nil {
						return fmt.Errorf("failed to delete RLS policy metadata %s for dropped table %s: %w; restoring index metadata %s failed: %v", policy.Name, stmt.Table, err, idxName, restoreErr)
					}
				}
				for _, restorePolicy := range tableRLSPolicies {
					if restoreErr := c.storeRLSPolicyDef(restorePolicy); restoreErr != nil {
						return fmt.Errorf("failed to delete RLS policy metadata %s for dropped table %s: %w; restoring RLS policy metadata %s failed: %v", policy.Name, stmt.Table, err, restorePolicy.Name, restoreErr)
					}
				}
				return fmt.Errorf("failed to delete RLS policy metadata %s for dropped table %s: %w", policy.Name, stmt.Table, err)
			}
		}
		if tableRLSWasEnabled {
			if err := c.deleteCatalogDef("rlst:" + strings.ToLower(stmt.Table)); err != nil {
				for _, idxName := range deletedIndexes {
					if restoreErr := c.storeIndexDef(tableIndexes[idxName]); restoreErr != nil {
						return fmt.Errorf("failed to delete RLS table metadata %s: %w; restoring index metadata %s failed: %v", stmt.Table, err, idxName, restoreErr)
					}
				}
				for _, policy := range tableRLSPolicies {
					if restoreErr := c.storeRLSPolicyDef(policy); restoreErr != nil {
						return fmt.Errorf("failed to delete RLS table metadata %s: %w; restoring RLS policy metadata %s failed: %v", stmt.Table, err, policy.Name, restoreErr)
					}
				}
				return fmt.Errorf("failed to delete RLS table metadata %s: %w", stmt.Table, err)
			}
		}
		if err := c.deleteTableDef(stmt.Table, tableDef); err != nil {
			for _, idxName := range deletedIndexes {
				if restoreErr := c.storeIndexDef(tableIndexes[idxName]); restoreErr != nil {
					return fmt.Errorf("failed to delete table metadata %s: %w; restoring index metadata %s failed: %v", stmt.Table, err, idxName, restoreErr)
				}
			}
			for _, policy := range tableRLSPolicies {
				if restoreErr := c.storeRLSPolicyDef(policy); restoreErr != nil {
					return fmt.Errorf("failed to delete table metadata %s: %w; restoring RLS policy metadata %s failed: %v", stmt.Table, err, policy.Name, restoreErr)
				}
			}
			if tableRLSWasEnabled {
				if restoreErr := c.storeRLSEnabledTable(stmt.Table); restoreErr != nil {
					return fmt.Errorf("failed to delete table metadata %s: %w; restoring RLS table metadata failed: %v", stmt.Table, err, restoreErr)
				}
			}
			return fmt.Errorf("failed to delete table metadata %s: %w", stmt.Table, err)
		}
	}

	if exists {
		if err := c.dropTableSearchIndexesLocked(stmt.Table); err != nil {
			return err
		}
	}

	if exists && tableDef.Temporary {
		if err := c.discardTemporaryWritesLocked(tableDef, tableIndexes); err != nil {
			return err
		}
	}

	// Record DDL undo entry for transaction rollback before deleting (not
	// for a temporary table, which a ROLLBACK does not bring back in MySQL).
	if c.isCurrentTxnActive() && exists && (tableDef == nil || !tableDef.Temporary) {
		entry := undoEntry{
			action:             undoDropTable,
			tableName:          stmt.Table,
			tableDef:           tableDef,
			tableTree:          c.tableTrees[stmt.Table],
			tableIndexes:       make(map[string]*IndexDef),
			tableIdxTrees:      make(map[string]btree.TreeStore),
			rlsPolicies:        tableRLSPolicies,
			rlsTableName:       stmt.Table,
			rlsTableWasEnabled: tableRLSWasEnabled,
			freesTrees:         true,
			partTrees:          partTrees,
		}
		for idxName, idxDef := range tableIndexes {
			entry.tableIndexes[idxName] = idxDef
		}
		for idxName, idxTree := range tableIdxTrees {
			entry.tableIdxTrees[idxName] = idxTree
		}
		c.appendUndoEntry(entry)
	}

	// A temporary table's pages go back to the free list at once
	// (discardTemporaryTreesLocked); other dropped trees once no reader
	// may hold them: at COMMIT of the DROP's transaction (its undo entry
	// keeps them until then), or now outside one
	// (catalog_dropped_tree_pages.go).
	if tableDef != nil && tableDef.Temporary {
		defer c.discardTemporaryTreesLocked(tableDef, c.tableTrees[stmt.Table], tableIdxTrees)
	} else if exists && !c.isCurrentTxnActive() {
		dropped := []btree.TreeStore{c.tableTrees[stmt.Table]}
		for _, t := range tableIdxTrees {
			dropped = append(dropped, t)
		}
		for _, t := range partTrees {
			dropped = append(dropped, t)
		}
		defer c.reclaimDroppedTrees(dropped...)
	}

	// Clean up table data B-tree
	delete(c.tableTrees, stmt.Table)
	for name := range partTrees {
		delete(c.tableTrees, name)
	}

	// Clean up indexes associated with this table
	if tableDef != nil {
		for idxName, idxDef := range c.indexes {
			if idxDef.TableName == stmt.Table {
				delete(c.indexes, idxName)
				delete(c.indexTrees, idxName)
			}
		}
	}
	if c.rlsManager != nil {
		for _, policy := range tableRLSPolicies {
			_ = c.rlsManager.DropPolicy(policy.TableName, policy.Name)
		}
		if tableRLSWasEnabled {
			c.rlsManager.DisableTable(stmt.Table)
		}
	}

	// Clean up views that reference this table (triggers, FTS indexes, stats)
	delete(c.stats, stmt.Table)
	delete(c.tables, stmt.Table)

	return nil
}

func (c *Catalog) ensureTableNotReferencedByForeignKeyLocked(tableName string) error {
	if c.foreignKeyChecksOff() {
		// MySQL lets FOREIGN_KEY_CHECKS=0 drop a referenced table
		// (mysqldump drops and recreates parents after their children).
		return nil
	}
	for _, refTableName := range c.tableNamesInKeyOrderLocked() {
		if strings.EqualFold(refTableName, tableName) {
			continue
		}
		table := c.tables[refTableName]
		for _, nfk := range foreignKeysByName(table) {
			if strings.EqualFold(nfk.fk.ReferencedTable, tableName) {
				return fmt.Errorf("cannot drop table %s: referenced by foreign key %s on table %s", tableName, nfk.name, refTableName)
			}
		}
	}
	return nil
}

// namedForeignKey is a foreign key with the name MySQL shows for it.
type namedForeignKey struct {
	fk   ForeignKeyDef
	name string
}

// foreignKeysByName lists t's foreign keys in MySQL's order, by name with
// case ignored, as the data dictionary keeps them: the key MySQL's
// 1828/1829/3730/3780 errors name is the first that applies.
func foreignKeysByName(t *TableDef) []namedForeignKey {
	out := make([]namedForeignKey, len(t.ForeignKeys))
	for i, fk := range t.ForeignKeys {
		out[i] = namedForeignKey{fk: fk, name: foreignKeyName(t, fk, i)}
	}
	sort.SliceStable(out, func(i, j int) bool {
		a, b := strings.ToLower(out[i].name), strings.ToLower(out[j].name)
		if a != b {
			return a < b
		}
		return out[i].name < out[j].name
	})
	return out
}

// tableNamesInKeyOrderLocked lists the catalog's tables in creation
// order (then by name, case ignored): MySQL meets the foreign keys
// referencing a table in the order they were made, child table by child
// table.
func (c *Catalog) tableNamesInKeyOrderLocked() []string {
	names := make([]string, 0, len(c.tables))
	for name := range c.tables {
		names = append(names, name)
	}
	sort.Slice(names, func(i, j int) bool {
		if ci, cj := c.tables[names[i]].CreatedAt, c.tables[names[j]].CreatedAt; ci != cj {
			return ci < cj
		}
		a, b := strings.ToLower(names[i]), strings.ToLower(names[j])
		if a != b {
			return a < b
		}
		return names[i] < names[j]
	})
	return names
}

// ensureTruncatableLocked refuses TRUNCATE of a table another table's
// foreign key references, as MySQL does (1701) unless FOREIGN_KEY_CHECKS=0:
// it ran as a DELETE, so it was refused only while children existed and
// otherwise went ahead.
func (c *Catalog) ensureTruncatableLocked(tableName string) error {
	if c.foreignKeyChecksOff() {
		return nil
	}
	for refTableName, table := range c.tables {
		if strings.EqualFold(refTableName, tableName) {
			continue
		}
		for i, fk := range table.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, tableName) {
				return fmt.Errorf("Cannot truncate a table referenced in a foreign key constraint (`%s`, CONSTRAINT `%s`)", refTableName, foreignKeyName(table, fk, i)) //nolint:staticcheck // MySQL's message (1701)
			}
		}
	}
	return nil
}

func (c *Catalog) ensureColumnNotUsedByForeignKeyLocked(tableName, colName string) error {
	return c.columnForeignKeyErrorLocked(tableName, colName, nil, true)
}

// columnForeignKeyErrorLocked returns MySQL's 1828 (a foreign key of the
// table uses colName) or, with others, 1829 (one referencing the table
// does), naming the first such key in MySQL's order; keys named in except
// (lower case) are being dropped and do not count.
func (c *Catalog) columnForeignKeyErrorLocked(tableName, colName string, except map[string]bool, others bool) error {
	table, exists := c.tables[tableName]
	if !exists {
		return ErrTableNotFound
	}
	// MySQL's 1828 and 1829 messages, with the constraint's name (MySQL's
	// generated t_ibfk_N for an unnamed one, foreignKeyName).
	for _, nfk := range foreignKeysByName(table) {
		if except[strings.ToLower(nfk.name)] {
			continue
		}
		for _, fkCol := range nfk.fk.Columns {
			if strings.EqualFold(fkCol, colName) {
				return fmt.Errorf("Cannot drop column '%s': needed in a foreign key constraint '%s'", colName, nfk.name) //nolint:staticcheck // MySQL's message (1828)
			}
		}
	}
	if !others {
		return nil
	}
	for _, refTableName := range c.tableNamesInKeyOrderLocked() {
		refTable := c.tables[refTableName]
		for _, nfk := range foreignKeysByName(refTable) {
			if !strings.EqualFold(nfk.fk.ReferencedTable, tableName) {
				continue
			}
			if strings.EqualFold(refTableName, tableName) && except[strings.ToLower(nfk.name)] {
				continue
			}
			for _, refCol := range nfk.fk.ReferencedColumns {
				if strings.EqualFold(refCol, colName) {
					return fmt.Errorf("Cannot drop column '%s': needed in a foreign key constraint '%s' of table '%s'", colName, nfk.name, refTableName) //nolint:staticcheck // MySQL's message (1829)
				}
			}
		}
	}
	return nil
}

// OwnColumnForeignKeyError returns MySQL's 1828 when a foreign key of
// table other than the ones named in except (lower case, dropped by the
// same statement) uses column: MySQL reports it before missing drop
// targets and key columns.
func (c *Catalog) OwnColumnForeignKeyError(table, column string, except map[string]bool) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if _, ok := c.tables[table]; !ok {
		return nil
	}
	return c.columnForeignKeyErrorLocked(table, column, except, false)
}

// ForeignKeyNames lists the names of table's foreign keys, as MySQL
// shows them.
func (c *Catalog) ForeignKeyNames(table string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return nil
	}
	var names []string
	for _, nfk := range foreignKeysByName(t) {
		names = append(names, nfk.name)
	}
	return names
}

// ColumnUsedByForeignKey returns MySQL's 1828/1829 error when a foreign
// key on table, or one referencing it, uses column; the engine checks it
// before taking a primary key column out of its key, as MySQL reports the
// foreign key first.
func (c *Catalog) ColumnUsedByForeignKey(table, column string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if _, ok := c.tables[table]; !ok {
		return nil
	}
	return c.ensureColumnNotUsedByForeignKeyLocked(table, column)
}

// hasOtherVisibleColumn reports whether table has a column besides the
// one at skip that is not the engine's own (functional key parts).
func hasOtherVisibleColumn(table *TableDef, skip int) bool {
	for i, col := range table.Columns {
		if i != skip && !col.Hidden {
			return true
		}
	}
	return false
}

func renameForeignKeyColumns(fks []ForeignKeyDef, oldName, newName string) bool {
	changed := false
	for i := range fks {
		for j, col := range fks[i].Columns {
			if strings.EqualFold(col, oldName) {
				fks[i].Columns[j] = newName
				changed = true
			}
		}
	}
	return changed
}

func renameReferencedForeignKeyColumns(fks []ForeignKeyDef, referencedTable, oldName, newName string) bool {
	changed := false
	for i := range fks {
		if !strings.EqualFold(fks[i].ReferencedTable, referencedTable) {
			continue
		}
		for j, col := range fks[i].ReferencedColumns {
			if strings.EqualFold(col, oldName) {
				fks[i].ReferencedColumns[j] = newName
				changed = true
			}
		}
	}
	return changed
}

type checkColumnRefVisitor struct {
	oldName string
	newName string
	rename  bool
	changed bool
	found   bool
}

func (v *checkColumnRefVisitor) matchName(name string) bool {
	if strings.EqualFold(name, v.oldName) {
		return true
	}
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 && dot < len(name)-1 {
		return strings.EqualFold(name[dot+1:], v.oldName)
	}
	return false
}

func (v *checkColumnRefVisitor) renameName(name string) string {
	if strings.EqualFold(name, v.oldName) {
		return v.newName
	}
	if dot := strings.LastIndexByte(name, '.'); dot >= 0 && dot < len(name)-1 && strings.EqualFold(name[dot+1:], v.oldName) {
		return name[:dot+1] + v.newName
	}
	return name
}

func (v *checkColumnRefVisitor) VisitIdentifier(expr *query.Identifier, ctx interface{}) interface{} {
	if v.matchName(expr.Name) {
		v.found = true
		if v.rename {
			expr.Name = v.renameName(expr.Name)
			v.changed = true
		}
	}
	return expr
}

func (v *checkColumnRefVisitor) VisitQualifiedIdentifier(expr *query.QualifiedIdentifier, ctx interface{}) interface{} {
	if strings.EqualFold(expr.Column, v.oldName) {
		v.found = true
		if v.rename {
			expr.Column = v.newName
			v.changed = true
		}
	}
	return expr
}

func (v *checkColumnRefVisitor) VisitColumnRef(expr *query.ColumnRef, ctx interface{}) interface{} {
	if strings.EqualFold(expr.Column, v.oldName) {
		v.found = true
		if v.rename {
			expr.Column = v.newName
			v.changed = true
		}
	}
	return expr
}

func (v *checkColumnRefVisitor) VisitBinaryExpr(expr *query.BinaryExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitUnaryExpr(expr *query.UnaryExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitFunctionCall(expr *query.FunctionCall, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitStringLiteral(expr *query.StringLiteral, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitNumberLiteral(expr *query.NumberLiteral, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitBooleanLiteral(expr *query.BooleanLiteral, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitNullLiteral(expr *query.NullLiteral, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitVectorLiteral(expr *query.VectorLiteral, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitPlaceholder(expr *query.PlaceholderExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitInExpr(expr *query.InExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitBetweenExpr(expr *query.BetweenExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitLikeExpr(expr *query.LikeExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitIsNullExpr(expr *query.IsNullExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitCastExpr(expr *query.CastExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitCaseExpr(expr *query.CaseExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitSubqueryExpr(expr *query.SubqueryExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitExistsExpr(expr *query.ExistsExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitStarExpr(expr *query.StarExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitJSONPathExpr(expr *query.JSONPathExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitJSONContainsExpr(expr *query.JSONContainsExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitAliasExpr(expr *query.AliasExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitMatchExpr(expr *query.MatchExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitWindowExpr(expr *query.WindowExpr, ctx interface{}) interface{} {
	return expr
}
func (v *checkColumnRefVisitor) VisitWindowSpec(expr *query.WindowSpec, ctx interface{}) interface{} {
	return expr
}

func checkExpressionReferencesColumn(expr query.Expression, colName string) bool {
	visitor := &checkColumnRefVisitor{oldName: colName}
	query.Walk(expr, visitor, nil)
	return visitor.found
}

func renameExpressionColumnReferences(expr query.Expression, oldName, newName string) bool {
	visitor := &checkColumnRefVisitor{oldName: oldName, newName: newName, rename: true}
	query.Walk(expr, visitor, nil)
	return visitor.changed
}

// ensureColumnNotUsedByCheck refuses to drop a column another column's
// CHECK or a table-level CHECK reads, with MySQL's 3959 message naming
// the constraint as SHOW CREATE TABLE does (tableChecks). A table-level
// CHECK that reads only the dropped column is not in the way: MySQL drops
// it with the column, and its position in table.Checks is returned.
func ensureColumnNotUsedByCheck(table *TableDef, colName string, dropColIdx int) ([]int, error) {
	names := tableChecks(table)
	k := 0
	name := func() string {
		n := ""
		if k < len(names) {
			n = names[k].name
		}
		k++
		return n
	}
	for i, col := range table.Columns {
		if declaredCheck(col) == "" {
			continue
		}
		n := name()
		if i == dropColIdx || col.Check == nil {
			continue
		}
		if checkExpressionReferencesColumn(col.Check, colName) {
			return nil, checkUsesColumnError(n, colName)
		}
	}
	var dropped []int
	for j, check := range table.Checks {
		n := name()
		if check.Check == nil {
			continue
		}
		if checkExpressionReferencesColumn(check.Check, colName) {
			if checkReadsOnlyColumn(check.Check, colName) {
				dropped = append(dropped, j)
				continue
			}
			return nil, checkUsesColumnError(n, colName)
		}
	}
	return dropped, nil
}

// ensureColumnNotRenamedUnderCheck refuses to rename a column any declared
// CHECK reads, its own column check included, as MySQL does (3959); with
// several, the error names the first by name, the order SHOW CREATE TABLE
// lists them in. Checks implied by the type (ENUM, UNSIGNED) follow the
// rename (renameCheckColumnReferences).
func ensureColumnNotRenamedUnderCheck(table *TableDef, colName string) error {
	return renamedUnderCheckExcept(table, colName, nil)
}

// RenamedColumnCheckError is the 3959 of an ALTER TABLE renaming column,
// which MySQL reports before the statement's other actions' errors;
// dropped holds the lower-case names of the CHECKs the statement drops,
// which are left out. It is nil when a dropped name is no CHECK of the
// table, whose own error comes first.
func (c *Catalog) RenamedColumnCheckError(table, column string, dropped map[string]bool) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, err := c.getTableLocked(table)
	if err != nil {
		return nil
	}
	if len(dropped) > 0 {
		have := map[string]bool{}
		for _, n := range tableChecks(t) {
			have[strings.ToLower(n.name)] = true
		}
		for n := range dropped {
			if !have[n] {
				return nil
			}
		}
	}
	return renamedUnderCheckExcept(t, column, dropped)
}

func renamedUnderCheckExcept(table *TableDef, colName string, skip map[string]bool) error {
	names := tableChecks(table)
	k := 0
	name := func() string {
		n := ""
		if k < len(names) {
			n = names[k].name
		}
		k++
		return n
	}
	first := ""
	note := func(n string) {
		if skip[strings.ToLower(n)] {
			return
		}
		if first == "" || strings.ToLower(n) < strings.ToLower(first) {
			first = n
		}
	}
	for _, col := range table.Columns {
		if declaredCheck(col) == "" {
			continue
		}
		n := name()
		if col.Check != nil && checkExpressionReferencesColumn(col.Check, colName) {
			note(n)
		}
	}
	for _, check := range table.Checks {
		n := name()
		if check.Check != nil && checkExpressionReferencesColumn(check.Check, colName) {
			note(n)
		}
	}
	if first != "" {
		return checkUsesColumnError(first, colName)
	}
	return nil
}

// checkReadsOnlyColumn reports whether every column expr reads is colName.
func checkReadsOnlyColumn(expr query.Expression, colName string) bool {
	for _, n := range unqualifiedColumnNames(expr) {
		if !strings.EqualFold(n, colName) {
			return false
		}
	}
	return true
}

func checkUsesColumnError(name, column string) error {
	return fmt.Errorf("Check constraint '%s' uses column '%s', hence column cannot be dropped or renamed.", name, column) //nolint:staticcheck // MySQL's message (3959)
}

func renameCheckColumnReferences(table *TableDef, oldName, newName string) bool {
	changed := false
	for i := range table.Columns {
		if table.Columns[i].Check == nil {
			continue
		}
		// Rename in a copy: the expression may belong to a cached CREATE
		// TABLE statement, which the same SQL text reuses (after DROP TABLE
		// the new table's CHECK named the renamed column).
		if chk := query.CloneExpression(table.Columns[i].Check); renameExpressionColumnReferences(chk, oldName, newName) {
			table.Columns[i].Check = chk
			table.Columns[i].CheckStr = exprToSQL(chk)
			changed = true
		}
	}
	for i := range table.Checks {
		if table.Checks[i].Check == nil {
			continue
		}
		if chk := query.CloneExpression(table.Checks[i].Check); renameExpressionColumnReferences(chk, oldName, newName) {
			table.Checks[i].Check = chk
			table.Checks[i].CheckStr = exprToSQL(chk)
			changed = true
		}
	}
	return changed
}

// CleanupFailedCreateTable removes table/index metadata created by a CREATE
// TABLE statement whose follow-up constraint/index creation failed. It does not
// record undo entries because the statement itself never succeeded.
func (c *Catalog) CleanupFailedCreateTable(tableName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	var indexNames []string
	for idxName, idxDef := range c.indexes {
		if idxDef != nil && idxDef.TableName == tableName {
			indexNames = append(indexNames, idxName)
		}
	}
	for _, idxName := range indexNames {
		if err := c.deleteIndexDef(idxName, c.indexes[idxName]); err != nil {
			return fmt.Errorf("failed to delete index metadata %s during CREATE TABLE cleanup: %w", idxName, err)
		}
	}
	if table, exists := c.tables[tableName]; exists {
		if err := c.deleteTableDef(tableName, table); err != nil {
			return fmt.Errorf("failed to delete table metadata %s during CREATE TABLE cleanup: %w", tableName, err)
		}
	}

	delete(c.tableTrees, tableName)
	for treeName := range c.tableTrees {
		if strings.HasPrefix(treeName, tableName+":") {
			delete(c.tableTrees, treeName)
		}
	}
	for _, idxName := range indexNames {
		delete(c.indexes, idxName)
		delete(c.indexTrees, idxName)
	}
	delete(c.stats, tableName)
	delete(c.tables, tableName)
	c.pruneFailedCreateTableUndoLocked(tableName, indexNames)
	return nil
}

func (c *Catalog) pruneFailedCreateTableUndoLocked(tableName string, indexNames []string) {
	indexSet := make(map[string]struct{}, len(indexNames))
	for _, idxName := range indexNames {
		indexSet[idxName] = struct{}{}
	}
	prune := func(undoLog []undoEntry) ([]undoEntry, []int) {
		if len(undoLog) == 0 {
			return undoLog, nil
		}
		out := undoLog[:0]
		var removed []int
		for pos, entry := range undoLog {
			remove := false
			switch entry.action {
			case undoCreateTable:
				remove = entry.tableName == tableName
			case undoCreateIndex:
				_, remove = indexSet[entry.indexName]
			}
			if remove {
				removed = append(removed, pos)
				continue
			}
			out = append(out, entry)
		}
		return out, removed
	}
	adjustSavepoints := func(savepoints []savepointEntry, removed []int) {
		if len(removed) == 0 {
			return
		}
		for i := range savepoints {
			shift := 0
			for _, pos := range removed {
				if pos < savepoints[i].undoPos {
					shift++
				}
			}
			savepoints[i].undoPos -= shift
			if savepoints[i].undoPos < 0 {
				savepoints[i].undoPos = 0
			}
		}
	}
	if ts := c.getCurrentTxn(); ts != nil {
		var removed []int
		ts.undoLog, removed = prune(ts.undoLog)
		adjustSavepoints(ts.savepoints, removed)
		return
	}
	var removed []int
	c.undoLog, removed = prune(c.undoLog)
	adjustSavepoints(c.savepoints, removed)
}

func (c *Catalog) AlterTableAddColumn(stmt *query.AlterTableStmt) (err error) {
	if err := validateDeclaredTypeIn(&stmt.Column, unknownTableCollation, c.storedTableCollation(stmt.Table)); err != nil {
		return err
	}
	// Exclusive against DML statements and commits (see schemaSeq); lock
	// order forUpdateMu -> c.mu.
	endDDL := c.beginTableDDL(stmt.Table)
	defer func() { endDDL(err == nil) }()
	// The rows are rewritten: readers see it whole.
	defer c.beginApply([]string{stmt.Table})()
	return c.runColumnDDL(func(p *columnDDLPhase) error { return c.alterTableAddColumnPhased(stmt, p) })
}

// alterTableAddColumnPhased is AlterTableAddColumn's body (runColumnDDL).
func (c *Catalog) alterTableAddColumnPhased(stmt *query.AlterTableStmt, p *columnDDLPhase) (err error) {
	// Validate table name
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}

	// Validate column name
	if err := validateColumnName(stmt.Column.Name); err != nil {
		return err
	}

	table, exists := c.tables[stmt.Table]
	if !exists {
		return ErrTableNotFound
	}

	// Check if column already exists
	for _, col := range table.Columns {
		if strings.EqualFold(col.Name, stmt.Column.Name) { // names are case-insensitive
			return fmt.Errorf("column %s already exists in table %s", stmt.Column.Name, stmt.Table)
		}
	}

	colDefault := columnDefault(&stmt.Column)
	newCol := ColumnDef{
		Name:              stmt.Column.Name,
		Type:              tokenTypeToColumnType(stmt.Column.Type),
		SQLType:           stmt.Column.SQLType,
		Comment:           stmt.Column.Comment,
		NotNull:           stmt.Column.NotNull,
		Unique:            stmt.Column.Unique,
		PrimaryKey:        stmt.Column.PrimaryKey,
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
		Invisible:         stmt.Column.Invisible || stmt.Column.Hidden,
		Hidden:            stmt.Column.Hidden,
		SRID:              stmt.Column.SRID,
	}
	if newCol.Hidden {
		newCol.Type = hiddenColumnType
	}
	if stmt.Column.Generated != nil && stmt.Column.Default != nil {
		return errGeneratedColumnDefault
	}
	if err := c.defaultExprAllowed(&newCol); err != nil {
		return err
	}
	if err := validateColumnDefault(&newCol); err != nil {
		return err
	}
	if stmt.Column.Generated != nil {
		// A generated column added to a table is computed for every
		// existing row (below), as MySQL does; it used to be refused.
		if err := c.generatedColumnAllowed(stmt.Column.Name, stmt.Column.Generated); err != nil {
			return err
		}
		if bad := unknownColumnIn(stmt.Column.Generated, table.Columns, stmt.Column.Name); bad != "" {
			return unknownGeneratedColumnError(bad)
		}
		gen, genExpr, gerr := generatedColumnSQL(&stmt.Column)
		if gerr != nil {
			return gerr
		}
		newCol.Generated, newCol.generatedExpr = gen, genExpr
		newCol.GeneratedKind = generatedKind(&stmt.Column)
		withNew := TableDef{Columns: append(append([]ColumnDef(nil), table.Columns...), newCol)}
		if err := generatedAutoIncrementError(&withNew); err != nil {
			return err
		}
		if err := generatedColumnOrderError(withNew.Columns); err != nil {
			return err // ADD g INT AS (g + 1)
		}
		for _, fk := range table.ForeignKeys {
			if err := storedGeneratedForeignKeyError(&withNew, fk); err != nil {
				return err
			}
		}
	}
	newCol.ForeignCharset = foreignCollation(newCol.Collation)
	newCol.Collation = normalizeCollation(newCol.Collation)
	if newCol.Collation == "" && table.Collation != "" && columnTakesCollation(&newCol) {
		newCol.Collation = table.Collation
		newCol.ForeignCharset = table.ForeignCharset
	}
	c.noteCollation([]ColumnDef{newCol})

	// Backfill existing rows with the default value for the new column
	tree, treeExists := c.rowStoreLocked(table)
	// Rewritten rows, written addColumnChunk at a time while the scan goes
	// on (catalog_alter_add_rows.go). The backfill writes directly to the
	// tree, so undoing only table.Columns would leave the stale trailing
	// value in storage and corrupt a later re-add of the column: a failed
	// backfill strips what it wrote, and the undo entry strips every row.
	var keys, vals [][]byte
	wrote := false
	oldColCount := len(table.Columns)
	defer func() {
		if err != nil && wrote {
			_ = stripRowColumns(tree, oldColCount)
		}
	}()
	var autoNumber int64 // values given to existing rows of a new AUTO_INCREMENT column
	txnActiveForUndo := c.isCurrentTxnActive()
	if treeExists {
		// The default is materialized lazily on the first row that actually
		// needs backfill, so an empty table stays lazy exactly like CREATE
		// TABLE (which never evaluates defaults).
		var defaultVal interface{}
		defaultEvaluated := false

		newColCount := oldColCount + 1
		// A STORED generated column (or a statement MySQL runs as
		// ALGORITHM=COPY) copies the table: a strict session refuses the
		// zero dates the rows hold (copiedZeroDateError).
		lenientCopy, _ := lenientWrite()
		copies := (stmt.CopyAlgorithm || stmt.Column.GeneratedStored) && !lenientCopy
		rowNum := 0

		// Scan all rows and append the default value
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("failed to scan table for ALTER TABLE: %w", err)
		}
		defer iter.Close()
		for iter.HasNext() {
			key, valueData, err := iter.Next()
			if err != nil {
				return fmt.Errorf("failed to read row during ALTER TABLE backfill: %w", err)
			}
			// Use oldColCount to decode to avoid automatic padding with nil
			vrow, err := decodeVersionedRow(valueData, oldColCount)
			if err != nil {
				return fmt.Errorf("failed to decode row in table %s during ALTER TABLE ADD COLUMN: %w", stmt.Table, err)
			}
			values := vrow.Data
			if copies && vrow.Version.DeletedAt == 0 {
				rowNum++
				if _, err := copiedZeroDateError(table, values, 0, len(values), -1, rowNum); err != nil {
					return err
				}
			}
			// Only update rows that are missing the new column
			if len(values) <= oldColCount {
				// Materialize the default on first need. Evaluation errors must
				// fail the ALTER: silently NULL-backfilling corrupts existing
				// rows (the swallow class fixed for the INSTEAD OF sites in
				// this file; buildInsertRow uses this message family for value
				// materialization).
				if newCol.defaultExpr != nil && defaultReadsColumns(table, newCol.defaultExpr) {
					// DEFAULT (b * 2): computed from each row, as in MySQL
					// (it failed with "Unknown column").
					dv, evalErr := evaluateExpression(c, values, table.Columns, newCol.defaultExpr, nil)
					if evalErr != nil {
						return fmt.Errorf("failed to evaluate value for column '%s': %w", stmt.Column.Name, evalErr)
					}
					one := []interface{}{dv}
					if typeErr := enforceColumnTypes(&TableDef{Columns: []ColumnDef{newCol}}, one); typeErr != nil {
						return fmt.Errorf("invalid default value for '%s': %w", stmt.Column.Name, typeErr)
					}
					defaultVal = one[0]
				} else if !defaultEvaluated && newCol.defaultExpr != nil {
					dv, evalErr := evaluateExpression(c, nil, nil, newCol.defaultExpr, nil)
					if evalErr != nil {
						return fmt.Errorf("failed to evaluate value for column '%s': %w", stmt.Column.Name, evalErr)
					}
					// Stored like an INSERT stores it: DEFAULT '0' on a
					// TINYINT column is the number 0, not the text '0'.
					one := []interface{}{dv}
					if typeErr := enforceColumnTypes(&TableDef{Columns: []ColumnDef{newCol}}, one); typeErr != nil {
						return fmt.Errorf("invalid default value for '%s': %w", stmt.Column.Name, typeErr)
					}
					defaultVal = one[0]
					defaultEvaluated = true
				} else if !defaultEvaluated && newCol.NotNull {
					// As MySQL: existing rows get the type's implicit
					// default, and an AUTO_INCREMENT column numbers them.
					defaultVal = implicitColumnDefault(&newCol)
					defaultEvaluated = true
				}
				fill := defaultVal
				if newCol.defaultExpr == nil && newCol.NotNull && vrow.Version.DeletedAt == 0 && newCol.SQLType != "" && zeroDateRefused(fill) {
					// The implicit zero date a NO_ZERO_DATE session refuses
					// (MySQL's 1292 for a table with rows).
					if lenient, _ := lenientWrite(); !lenient {
						s, _ := fill.(string)
						return fmt.Errorf("column '%s': %w", newCol.Name, incorrectTemporal(declaredLimitsFor(newCol.SQLType).temporal, s))
					}
				}
				if newCol.generatedExpr != nil {
					// Computed from the row itself.
					v, gerr := evaluateExpression(c, values, table.Columns, newCol.generatedExpr, nil)
					if gerr != nil {
						return fmt.Errorf("generated column '%s': %w", newCol.Name, gerr)
					}
					fill = v
					if newCol.SQLType != "" && v != nil {
						if fill, gerr = declaredLimitsFor(newCol.SQLType).apply(v); gerr != nil {
							return fmt.Errorf("generated column '%s': %w", newCol.Name, gerr)
						}
					}
				}
				if newCol.AutoIncrement && newCol.defaultExpr == nil {
					// Live rows only; a deleted row's tombstone has none.
					fill = nil
					if vrow.Version.DeletedAt == 0 {
						autoNumber++
						fill = autoNumber
					}
				}
				for len(values) < newColCount {
					values = append(values, fill)
				}
				// Update the VersionedRow and re-encode (binary-safe).
				vrow.Data = values
				newData, err := encodeVersionedRowFull(vrow.Data, vrow.Version)
				if err != nil {
					return fmt.Errorf("failed to encode row during ALTER TABLE ADD COLUMN: %w", err)
				}
				keys = append(keys, append([]byte(nil), key...))
				vals = append(vals, newData)
				if len(keys) == addColumnChunk {
					wrote = true
					if err := putRows(tree, keys, vals); err != nil {
						return fmt.Errorf("failed to update row during ALTER TABLE backfill: %w", err)
					}
					keys, vals = nil, nil
				}
			}
		}
		wrote = wrote || len(keys) > 0
		if err := putRows(tree, keys, vals); err != nil {
			return fmt.Errorf("failed to update row during ALTER TABLE backfill: %w", err)
		}
	}

	// The rows are written: the definition changes under the exclusive
	// lock (catalog_column_ddl_phase.go).
	if err := p.publish(); err != nil {
		return err
	}
	// Save undo entry before modification
	if txnActiveForUndo {
		oldCols := make([]ColumnDef, len(table.Columns))
		copy(oldCols, table.Columns)
		c.appendUndoEntry(undoEntry{
			action:       undoAlterAddColumn,
			tableName:    stmt.Table,
			oldColumns:   oldCols,
			stripColumns: oldColCount,
		})
	}

	table.Columns = append(table.Columns, newCol)
	table.buildColumnIndexCache()
	if newCol.AutoIncrement && autoNumber > atomic.LoadInt64(&table.AutoIncSeq) {
		atomic.StoreInt64(&table.AutoIncSeq, autoNumber)
	}

	// Store updated table definition
	return c.storeTableDef(table)
}

func (c *Catalog) AlterTableDropColumn(stmt *query.AlterTableStmt) (err error) {
	// Exclusive against DML statements and commits (see schemaSeq); lock
	// order forUpdateMu -> c.mu.
	endDDL := c.beginTableDDL(stmt.Table)
	defer func() { endDDL(err == nil) }()
	// The rows are rewritten: readers see it whole.
	defer c.beginApply([]string{stmt.Table})()
	return c.runColumnDDL(func(p *columnDDLPhase) error { return c.alterTableDropColumnPhased(stmt, p) })
}

// alterTableDropColumnPhased is AlterTableDropColumn's body (runColumnDDL).
func (c *Catalog) alterTableDropColumnPhased(stmt *query.AlterTableStmt, p *columnDDLPhase) (err error) {
	// Validate table name
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}

	table, exists := c.tables[stmt.Table]
	if !exists {
		return ErrTableNotFound
	}

	// Column name to drop can be in Column.Name (from parser) or NewName (legacy/tests)
	colName := stmt.Column.Name
	if colName == "" {
		colName = stmt.NewName
	}

	// Validate column name
	if err := validateColumnName(colName); err != nil {
		return err
	}
	colIdx := -1
	for i, col := range table.Columns {
		if strings.EqualFold(col.Name, colName) {
			colIdx = i
			break
		}
	}
	if colIdx < 0 {
		return fmt.Errorf("Can't DROP '%s'; check that column/key exists", colName) //nolint:staticcheck // MySQL's message (1091)
	}

	// Save original column count before modification
	originalColCount := len(table.Columns)

	if !hasOtherVisibleColumn(table, colIdx) {
		return errors.New("You can't delete all columns with ALTER TABLE; use DROP TABLE instead") //nolint:staticcheck // MySQL's message (1090)
	}

	// Cannot drop primary key column
	if table.isPrimaryKeyColumn(table.Columns[colIdx].Name) {
		return fmt.Errorf("cannot drop PRIMARY KEY column '%s'", colName)
	}
	if err := c.ensureColumnNotUsedByForeignKeyLocked(stmt.Table, colName); err != nil {
		return err
	}
	droppedChecks, err := ensureColumnNotUsedByCheck(table, colName, colIdx)
	if err != nil {
		return err
	}
	if err := partitionColumnInUseError(table, colName); err != nil {
		return err
	}
	if err := ensureColumnNotUsedByGenerated(table, colName); err != nil {
		return err
	}

	dropIndexes := make(map[string]*IndexDef)
	dropIdxTrees := make(map[string]btree.TreeStore)
	for idxName, idxDef := range c.indexes {
		if idxDef.TableName != stmt.Table {
			continue
		}
		for _, idxCol := range idxDef.Columns {
			if strings.EqualFold(idxCol, colName) {
				dropIndexes[idxName] = idxDef
				if idxTree, ok := c.indexTrees[idxName]; ok {
					dropIdxTrees[idxName] = idxTree
				}
				break
			}
		}
	}
	// Rewrite the rows now, addColumnChunk at a time while the scan goes
	// on (catalog_alter_drop_rows.go), keeping each row's dropped value
	// for the undo entry. Until the table definition changes, a failure
	// puts the values back.
	tree, exists := c.rowStoreLocked(table)
	dropped := &droppedColumnValues{col: colIdx, n: originalColCount, log: c.newRowValueLog()}
	rowsHandedOff, valuesHandedOff := false, false
	defer func() {
		if err != nil && !rowsHandedOff && exists {
			if rerr := dropped.restore(tree); rerr != nil {
				err = fmt.Errorf("%w; restoring rows failed: %v", err, rerr)
			}
		}
		if !valuesHandedOff {
			dropped.close()
		}
	}()
	if exists {
		if err := dropRowColumn(tree, dropped); err != nil {
			return fmt.Errorf("table %s: %w", stmt.Table, err)
		}
	}
	// The rows are written: the definition changes under the exclusive
	// lock (catalog_column_ddl_phase.go).
	if err := p.publish(); err != nil {
		return err
	}
	var undo *undoEntry
	if c.isCurrentTxnActive() {
		oldCols := make([]ColumnDef, len(table.Columns))
		copy(oldCols, table.Columns)
		entry := undoEntry{
			action:          undoAlterDropColumn,
			oldHistogram:    saveColumnHistogram(table, colName),
			tableName:       stmt.Table,
			oldColumns:      oldCols,
			droppedValues:   dropped,
			droppedIndexes:  make(map[string]*IndexDef),
			droppedIdxTrees: make(map[string]btree.TreeStore),
		}
		for idxName, idxDef := range dropIndexes {
			entry.droppedIndexes[idxName] = idxDef
		}
		for idxName, idxTree := range dropIdxTrees {
			entry.droppedIdxTrees[idxName] = idxTree
		}
		undo = &entry
	}

	var deletedIndexNames []string
	for idxName, idxDef := range dropIndexes {
		if idxDef.Temporary {
			continue
		}
		if err := c.deleteCatalogDef("idx:" + idxName); err != nil {
			return fmt.Errorf("failed to delete index metadata %s for dropped column %s.%s: %w", idxName, stmt.Table, colName, err)
		}
		deletedIndexNames = append(deletedIndexNames, idxName)
	}
	restoreDroppedIndexMetadata := func(primary error) error {
		for _, idxName := range deletedIndexNames {
			if restoreErr := c.storeIndexDef(dropIndexes[idxName]); restoreErr != nil {
				return fmt.Errorf("%w; restoring index metadata %s failed: %v", primary, idxName, restoreErr)
			}
		}
		return primary
	}
	if undo != nil {
		c.appendUndoEntry(*undo)
		valuesHandedOff = true // the undo entry keeps the dropped values
	}
	// From here the undo entry (or, outside a transaction, the new
	// definition) owns the rewritten rows.
	rowsHandedOff = true
	if len(droppedChecks) > 0 {
		// CHECKs reading only the dropped column go with it (MySQL);
		// the others keep the names they have now.
		oldChecks := cloneCheckDefs(table.Checks)
		freezeCheckNames(table)
		kept := make([]CheckDef, 0, len(table.Checks))
		for j, chk := range table.Checks {
			if !containsInt(droppedChecks, j) {
				kept = append(kept, chk)
			}
		}
		table.Checks = kept
		if undo != nil {
			c.appendUndoEntry(undoEntry{action: undoAlterChecks, tableName: stmt.Table, oldChecks: oldChecks})
		}
	}

	// Remove column from definition, in a new slice: lock-free readers
	// (snapshots, ANALYZE's scan) may hold the old one, which an in-place
	// append would shift under them.
	remaining := make([]ColumnDef, 0, len(table.Columns)-1)
	remaining = append(remaining, table.Columns[:colIdx]...)
	table.Columns = append(remaining, table.Columns[colIdx+1:]...)
	dropColumnHistogram(table, colName)
	table.buildColumnIndexCache()

	// Drop any indexes on the dropped column
	for idxName := range dropIndexes {
		delete(c.indexes, idxName)
		delete(c.indexTrees, idxName)
	}
	if err := c.dropColumnFTSIndexesLocked(stmt.Table, colName); err != nil {
		return restoreDroppedIndexMetadata(err)
	}

	if err := c.storeTableDef(table); err != nil {
		return restoreDroppedIndexMetadata(err)
	}
	return nil
}

// renamedForeignKeys prepares generated names on a copy so a collision
// is rejected before deleting the original table metadata. Unnamed keys
// without a stored name already derive it from the table name.
func renamedForeignKeys(t *TableDef, newName string) ([]ForeignKeyDef, error) {
	if len(t.ForeignKeys) == 0 {
		return nil, nil
	}
	next := &TableDef{Name: newName, ForeignKeys: cloneForeignKeys(t.ForeignKeys)}
	seen := make(map[string]bool, len(next.ForeignKeys))
	for i := range next.ForeignKeys {
		fk := &next.ForeignKeys[i]
		if fk.NameGenerated {
			if pos := strings.LastIndex(fk.Name, "_ibfk_"); pos >= 0 {
				fk.Name = newName + fk.Name[pos:]
			}
		}
		name := foreignKeyName(next, *fk, i)
		lower := strings.ToLower(name)
		if seen[lower] {
			return nil, fmt.Errorf("Duplicate foreign key constraint name '%s'", name) //nolint:staticcheck // MySQL's message (1826)
		}
		seen[lower] = true
	}
	return next.ForeignKeys, nil
}

// moveRenameStateLocked follows the same table in both directions, including
// rollback. Renaming does not change a definition's age or its ownership.
func (c *Catalog) moveRenameStateLocked(from, to string) {
	old, next := strings.ToLower(from), strings.ToLower(to)
	if old != next {
		if v, ok := c.tableDefinedAt.LoadAndDelete(old); ok {
			c.tableDefinedAt.Store(next, v)
		} else {
			c.tableDefinedAt.Delete(next)
		}
		if ts := c.getCurrentTxn(); ts != nil && ts.ownDefs != nil {
			if ts.ownDefs[old] {
				ts.ownDefs[next] = true
			} else {
				delete(ts.ownDefs, next)
			}
			delete(ts.ownDefs, old)
		}
	}
	if stats := c.stats[from]; stats != nil {
		moved := cloneTableStats(stats)
		moved.TableName = to
		delete(c.stats, from)
		c.stats[to] = moved
	}
}

func (c *Catalog) AlterTableRename(stmt *query.AlterTableStmt) error {
	// Not between a long DDL's phases: a renamed table's rows would be
	// reachable under a name its DDL did not mark (catalog_ddl_marks.go).
	c.ddlMu.Lock()
	defer c.ddlMu.Unlock()
	return c.alterTableRename(stmt)
}

func (c *Catalog) alterTableRename(stmt *query.AlterTableStmt) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	// Validate old table name
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}

	// Validate new table name
	if err := validateTableName(stmt.NewName); err != nil {
		return err
	}

	table, exists := c.tables[stmt.Table]
	if !exists {
		return ErrTableNotFound
	}

	if _, exists := c.tables[stmt.NewName]; exists {
		return fmt.Errorf("table '%s' already exists", stmt.NewName)
	}

	keys, err := renamedForeignKeys(table, stmt.NewName)
	if err != nil {
		return err
	}

	if err := c.renameTemporaryWritesLocked(table, stmt.NewName); err != nil {
		return err
	}
	if err := c.deleteTableDef(stmt.Table, table); err != nil {
		return fmt.Errorf("failed to delete renamed table metadata %s: %w", stmt.Table, err)
	}

	// Save undo entry before modification
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:          undoAlterRename,
			tableName:       stmt.Table,
			oldName:         stmt.Table,
			newName:         stmt.NewName,
			oldForeignKeys:  table.ForeignKeys,
			oldChecks:       cloneCheckDefs(table.Checks),
			oldColumnChecks: columnChecksOf(table),
		})
	}
	table.ForeignKeys = keys
	renameGeneratedCheckNames(table, stmt.Table, stmt.NewName)

	// Update table name in all maps
	delete(c.tables, stmt.Table)
	c.tables[stmt.NewName] = table
	c.moveRenameStateLocked(stmt.Table, stmt.NewName)

	if tree, exists := c.tableTrees[stmt.Table]; exists {
		delete(c.tableTrees, stmt.Table)
		c.tableTrees[stmt.NewName] = tree
	}
	c.renamePartitionTreesLocked(table, stmt.Table, stmt.NewName)

	// Update index references
	var changedIndexes []*IndexDef
	for _, idxDef := range c.indexes {
		if idxDef.TableName == stmt.Table {
			idxDef.TableName = stmt.NewName
			changedIndexes = append(changedIndexes, idxDef)
		}
	}
	if err := c.renameFTSTableLocked(stmt.Table, stmt.NewName); err != nil {
		return err
	}

	changedFKTables := make(map[string]*TableDef)
	for tableName, tbl := range c.tables {
		for i := range tbl.ForeignKeys {
			if strings.EqualFold(tbl.ForeignKeys[i].ReferencedTable, stmt.Table) {
				tbl.ForeignKeys[i].ReferencedTable = stmt.NewName
				changedFKTables[tableName] = tbl
			}
		}
	}

	table.Name = stmt.NewName

	if err := c.storeTableDef(table); err != nil {
		return fmt.Errorf("failed to persist renamed table: %w", err)
	}
	for _, idxDef := range changedIndexes {
		if err := c.storeIndexDef(idxDef); err != nil {
			return fmt.Errorf("failed to store index metadata %s after renaming table %s to %s: %w", idxDef.Name, stmt.Table, stmt.NewName, err)
		}
	}
	for tableName, tbl := range changedFKTables {
		if tableName == stmt.NewName {
			continue
		}
		if err := c.storeTableDef(tbl); err != nil {
			return fmt.Errorf("failed to store foreign key metadata for table %s after renaming referenced table %s to %s: %w", tableName, stmt.Table, stmt.NewName, err)
		}
	}
	if err := c.renameRLSTableLocked(stmt.Table, stmt.NewName); err != nil {
		return err
	}
	return c.renameTriggerTableLocked(stmt.Table, stmt.NewName)
}

// renamePartitionTreesLocked moves the trees of a partitioned table's
// partitions ("table:partition") to the table's new name, and the table's
// and partitions' tuple counters (autovacuum). The trees stayed under the
// old name, so a renamed partitioned table read as empty and INSERT failed
// with "partition tree ... not found" until the next open.
func (c *Catalog) renamePartitionTreesLocked(table *TableDef, oldName, newName string) {
	moves := [][2]string{{oldName, newName}}
	if table.Partition != nil {
		for _, p := range table.Partition.Partitions {
			from, to := oldName+":"+p.Name, newName+":"+p.Name
			if tree, ok := c.tableTrees[from]; ok {
				delete(c.tableTrees, from)
				c.tableTrees[to] = tree
			}
			moves = append(moves, [2]string{from, to})
		}
	}
	c.vacuumMu.Lock()
	defer c.vacuumMu.Unlock()
	for _, m := range moves {
		if n, ok := c.deadTuples[m[0]]; ok {
			delete(c.deadTuples, m[0])
			c.deadTuples[m[1]] = n
		}
		if n, ok := c.liveTuples[m[0]]; ok {
			delete(c.liveTuples, m[0])
			c.liveTuples[m[1]] = n
		}
	}
}

// renameRLSTableLocked moves a renamed table's row-level security (its
// enabled flag and policies) to the new name, in the manager and in the
// catalog. It stayed under the old name, so after RENAME TABLE every row
// was visible to every user. The rename undo calls it in reverse.
func (c *Catalog) renameRLSTableLocked(oldName, newName string) error {
	if c.rlsManager == nil {
		return nil
	}
	enabled := c.rlsManager.IsEnabled(oldName)
	policies := c.rlsManager.GetTablePolicies(oldName)
	for _, p := range policies {
		if err := c.deleteCatalogDef("rlsp:" + strings.ToLower(oldName) + ":" + strings.ToLower(p.Name)); err != nil {
			return fmt.Errorf("failed to move RLS policy %s of renamed table %s: %w", p.Name, oldName, err)
		}
		_ = c.rlsManager.DropPolicy(oldName, p.Name)
		moved := *p
		moved.TableName = newName
		if err := c.rlsManager.CreatePolicy(&moved); err != nil {
			return fmt.Errorf("failed to move RLS policy %s of renamed table %s: %w", p.Name, oldName, err)
		}
		if err := c.storeRLSPolicyDef(&moved); err != nil {
			return fmt.Errorf("failed to store RLS policy %s of renamed table %s: %w", p.Name, oldName, err)
		}
	}
	if enabled {
		c.rlsManager.DisableTable(oldName)
		c.rlsManager.EnableTable(newName)
		if err := c.deleteCatalogDef("rlst:" + strings.ToLower(oldName)); err != nil {
			return fmt.Errorf("failed to move RLS state of renamed table %s: %w", oldName, err)
		}
		if err := c.storeRLSEnabledTable(newName); err != nil {
			return fmt.Errorf("failed to store RLS state of renamed table %s: %w", newName, err)
		}
	}
	return nil
}

// renameTriggerTableLocked moves the triggers of a renamed table to its new
// name, in the catalog and in their stored CREATE TRIGGER text. They kept
// the old name: they stopped firing, and the next open failed (or, since
// orphans are skipped, lost them). Each moved trigger is recorded like a
// DROP TRIGGER + CREATE TRIGGER so ROLLBACK restores it.
func (c *Catalog) renameTriggerTableLocked(oldName, newName string) error {
	var names []string
	for name, t := range c.triggers {
		if strings.EqualFold(t.Table, oldName) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		old := c.triggers[name]
		oldSQL := c.triggerSQL[name]
		moved := cloneCreateTriggerStmt(old)
		moved.Table = newName
		sql := renameTriggerTableSQL(oldSQL, newName)
		if sql == "" {
			sql = createTriggerSQL(moved)
		}
		moved.RawSQL = sql
		if err := c.storeTriggerDef(name, sql); err != nil {
			return fmt.Errorf("failed to store trigger metadata %s after renaming table %s to %s: %w", name, oldName, newName, err)
		}
		if c.isCurrentTxnActive() {
			c.appendUndoEntry(undoEntry{action: undoDropTrigger, triggerName: name, triggerStmt: cloneCreateTriggerStmt(old), triggerSQL: oldSQL})
		}
		c.triggers[name] = moved
		c.triggerSQL[name] = sql
	}
	return nil
}

// renameTriggerTableSQL replaces the table name after ON in CREATE TRIGGER
// text, keeping the rest (the body) as written; "" when not found.
func renameTriggerTableSQL(sql, newName string) string {
	tokens, err := query.Tokenize(sql)
	if err != nil {
		return ""
	}
	for i := 0; i+1 < len(tokens); i++ {
		if tokens[i].Type != query.TokenOn {
			continue
		}
		t := tokens[i+1]
		if t.End <= t.Pos || t.End > len(sql) {
			return ""
		}
		return sql[:t.Pos] + "`" + strings.ReplaceAll(newName, "`", "``") + "`" + sql[t.End:]
	}
	return ""
}

func (c *Catalog) AlterTableRenameColumn(stmt *query.AlterTableStmt) (err error) {
	// Exclusive against DML statements and commits (see schemaSeq); lock
	// order forUpdateMu -> c.mu.
	defer c.lockDDLExclusive()()
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()

	// Validate table name
	if err := validateTableName(stmt.Table); err != nil {
		return err
	}

	// Validate old column name
	if err := validateColumnName(stmt.OldName); err != nil {
		return err
	}

	// Validate new column name
	if err := validateColumnName(stmt.NewName); err != nil {
		return err
	}

	table, exists := c.tables[stmt.Table]
	if !exists {
		return ErrTableNotFound
	}

	// Reject renames onto an existing column name: two same-named columns
	// would silently shadow each other in the column-index cache (last one
	// wins), misrouting reads and writes. Mirrors AddColumn's duplicate
	// guard; the old column itself is excluded so a case-variant rename of
	// one column stays legal.
	for _, col := range table.Columns {
		if !strings.EqualFold(col.Name, stmt.OldName) && strings.EqualFold(col.Name, stmt.NewName) {
			return fmt.Errorf("column %s already exists in table %s", stmt.NewName, stmt.Table)
		}
	}
	if !strings.EqualFold(stmt.OldName, stmt.NewName) {
		if err := partitionColumnInUseError(table, stmt.OldName); err != nil {
			return err
		}
		if err := ensureColumnNotUsedByGenerated(table, stmt.OldName); err != nil {
			return err
		}
		if err := ensureColumnNotRenamedUnderCheck(table, stmt.OldName); err != nil {
			return err
		}
	}

	found := false
	for i, col := range table.Columns {
		if strings.EqualFold(col.Name, stmt.OldName) {
			// Save undo entry before modification
			if c.isCurrentTxnActive() {
				c.appendUndoEntry(undoEntry{
					action:               undoAlterRenameColumn,
					tableName:            stmt.Table,
					oldName:              col.Name,
					oldHistogram:         saveColumnHistogram(table, col.Name),
					newName:              stmt.NewName,
					oldPrimaryKeyColumns: append([]string{}, table.PrimaryKey...),
				})
			}
			table.Columns[i].Name = stmt.NewName
			found = true
			// Update primary key reference if needed
			// Update PK column names if needed
			for i, pkCol := range table.PrimaryKey {
				if strings.EqualFold(pkCol, stmt.OldName) {
					table.PrimaryKey[i] = stmt.NewName
				}
			}
			break
		}
	}
	if !found {
		return fmt.Errorf("column '%s' does not exist in table '%s'", stmt.OldName, stmt.Table)
	}

	table.buildColumnIndexCache()
	renameCheckColumnReferences(table, stmt.OldName, stmt.NewName)

	if err := c.renameFTSColumnLocked(stmt.Table, stmt.OldName, stmt.NewName); err != nil {
		return err
	}

	// Update index column references
	var changedIndexes []*IndexDef
	for _, idxDef := range c.indexes {
		if idxDef.TableName == stmt.Table {
			for i, idxCol := range idxDef.Columns {
				if strings.EqualFold(idxCol, stmt.OldName) {
					idxDef.Columns[i] = stmt.NewName
					changedIndexes = append(changedIndexes, idxDef)
				}
			}
		}
	}
	changedFKTables := make(map[string]*TableDef)
	if renameForeignKeyColumns(table.ForeignKeys, stmt.OldName, stmt.NewName) {
		changedFKTables[stmt.Table] = table
	}
	for tableName, tbl := range c.tables {
		if renameReferencedForeignKeyColumns(tbl.ForeignKeys, stmt.Table, stmt.OldName, stmt.NewName) {
			changedFKTables[tableName] = tbl
		}
	}

	if err := c.storeWithoutColumnHistogram(table, stmt.OldName); err != nil {
		return err
	}
	for _, idxDef := range changedIndexes {
		if err := c.storeIndexDef(idxDef); err != nil {
			return fmt.Errorf("failed to store index metadata %s after renaming column %s.%s: %w", idxDef.Name, stmt.Table, stmt.OldName, err)
		}
	}
	for tableName, tbl := range changedFKTables {
		if tableName == stmt.Table {
			continue
		}
		if err := c.storeTableDef(tbl); err != nil {
			return fmt.Errorf("failed to store foreign key metadata for table %s after renaming column %s.%s: %w", tableName, stmt.Table, stmt.OldName, err)
		}
	}
	return nil
}

func (c *Catalog) GetTable(name string) (*TableDef, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(name)
	if err != nil {
		return nil, err
	}
	return cloneTableDef(table), nil
}

// ColumnExists reports whether table has a column named column (any case),
// without copying the table definition as GetTable does; found is false
// when there is no such table.
func (c *Catalog) ColumnExists(table, column string) (exists, found bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, err := c.getTableLocked(table)
	if err != nil {
		return false, false
	}
	return t.GetColumnIndex(column) >= 0, true
}

// DeclaredColumnTypes returns the names and declared types (SQLType, ""
// when unknown) of a table's columns, for result metadata.
func (c *Catalog) DeclaredColumnTypes(name string) (names, types []string, invisible []bool, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(name)
	if err != nil {
		return nil, nil, nil, false
	}
	names = make([]string, len(table.Columns))
	types = make([]string, len(table.Columns))
	invisible = make([]bool, len(table.Columns))
	for i, col := range table.Columns {
		names[i], types[i], invisible[i] = col.Name, col.SQLType, col.Invisible
	}
	return names, types, invisible, true
}

// GetTableIndexes returns copies of the secondary indexes defined on a table,
// used by SHOW INDEX.
func (c *Catalog) GetTableIndexes(table string) []IndexDef {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var sorted []*IndexDef
	for _, idx := range c.indexes {
		if idx != nil && !idx.Hidden && strings.EqualFold(idx.TableName, table) {
			sorted = append(sorted, idx)
		}
	}
	if t := c.tables[table]; t != nil {
		sortTableIndexes(t, sorted) // MySQL's order (SHOW INDEX, dumps)
	}
	out := make([]IndexDef, len(sorted))
	for i, idx := range sorted {
		out[i] = *idx
	}
	return out
}

// PrimaryKeyFoldIndex returns the catalog name of the hidden unique index
// enforcing table's case-insensitive primary key ("" without one). It is
// named "<table>__pk_ci" when created and keeps that name when the table
// is renamed, so callers must not derive it from the table's name.
func (c *Catalog) PrimaryKeyFoldIndex(table string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for name, idx := range c.indexes {
		if idx.Hidden && strings.HasSuffix(name, "__pk_ci") && strings.EqualFold(idx.TableName, table) {
			return name
		}
	}
	return ""
}

// PrimaryKeyFolds reports whether a table's primary key has a column with
// a case-insensitive collation.
func (c *Catalog) PrimaryKeyFolds(table string) ([]string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t := c.tables[table]
	if t == nil || len(t.PrimaryKey) == 0 {
		return nil, false
	}
	return append([]string(nil), t.PrimaryKey...), indexFolds(t, t.PrimaryKey)
}

func (c *Catalog) getTableLocked(name string) (*TableDef, error) {
	table, exists := c.tables[name]
	if !exists {
		// Check if it's a foreign table - return a synthetic TableDef
		if ft, ok := c.foreignTables[name]; ok {
			synthetic := &TableDef{
				Name:    ft.TableName,
				Type:    "foreign",
				Columns: ft.Columns,
			}
			return synthetic, nil
		}
		return nil, ErrTableNotFound
	}
	return table, nil
}

// getCachedTable returns a TableDef from the schema cache without acquiring
// Catalog.mu. The caller must verify the entry is still valid by comparing
// the returned version with c.schemaVersion.
func (c *Catalog) getCachedTable(name string) (*TableDef, uint64, bool) {
	c.schemaCacheMu.RLock()
	def, ok := c.schemaCache[name]
	ver := c.schemaVersion.Load()
	c.schemaCacheMu.RUnlock()
	if !ok {
		return nil, 0, false
	}
	return def, ver, true
}

// putCachedTable stores a TableDef in the schema cache. Must be called while
// holding Catalog.mu (or after a DDL operation) so the version is consistent.
func (c *Catalog) putCachedTable(name string, def *TableDef) {
	c.schemaCacheMu.Lock()
	if c.schemaCache == nil {
		c.schemaCache = make(map[string]*TableDef)
	}
	c.schemaCache[name] = def
	c.schemaCacheMu.Unlock()
}

// SchemaVersion is incremented by every DDL the catalog applies.
func (c *Catalog) SchemaVersion() uint64 { return c.schemaVersion.Load() }

// invalidateSchemaCache clears all cached entries and bumps schemaVersion.
// Call after any DDL operation.
func (c *Catalog) invalidateSchemaCache() {
	c.schemaVersion.Add(1)
	c.schemaCacheMu.Lock()
	c.schemaCache = make(map[string]*TableDef)
	c.schemaCacheMu.Unlock()
	// DDL changes the schema, so any cached query results may now be stale or
	// reference a dropped/altered table. The query result cache only tracked DML
	// invalidation; DDL must flush it too (otherwise a SELECT could serve rows
	// from a table that was just DROPped or ALTERed). DDL is rare, so flush all.
	c.invalidateQueryCacheAll()
}

func (c *Catalog) CreateView(name string, query *query.SelectStmt) error {
	return c.CreateViewSQL(name, query, "")
}

func (c *Catalog) CreateViewSQL(name string, viewQuery *query.SelectStmt, sql string) error {
	return c.createViewSQL(name, viewQuery, sql, false)
}

func (c *Catalog) CreateTemporaryViewSQL(name string, viewQuery *query.SelectStmt, sql string) error {
	return c.createViewSQL(name, viewQuery, sql, true)
}

func (c *Catalog) createViewSQL(name string, viewQuery *query.SelectStmt, sql string, temporary bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	if _, exists := c.views[name]; exists {
		return ErrTableExists
	}
	if _, exists := c.tables[name]; exists {
		return ErrTableExists
	}
	if c.viewSQL == nil {
		c.viewSQL = make(map[string]string)
	}
	if c.viewTemporary == nil {
		c.viewTemporary = make(map[string]bool)
	}
	c.views[name] = viewQuery
	if strings.TrimSpace(sql) == "" {
		sql = createViewSQL(name, viewQuery)
	}
	c.viewSQL[name] = strings.TrimSpace(sql)
	c.viewTemporary[name] = temporary
	c.noteViewCreated(name, false)
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:        undoCreateView,
			viewName:      name,
			viewSQL:       c.viewSQL[name],
			viewTemporary: temporary,
		})
	}
	return nil
}

func (c *Catalog) CreateOrReplaceViewSQL(name string, viewQuery *query.SelectStmt, sql string) error {
	return c.createOrReplaceViewSQL(name, viewQuery, sql, false)
}

func (c *Catalog) CreateOrReplaceTemporaryViewSQL(name string, viewQuery *query.SelectStmt, sql string) error {
	return c.createOrReplaceViewSQL(name, viewQuery, sql, true)
}

func (c *Catalog) createOrReplaceViewSQL(name string, viewQuery *query.SelectStmt, sql string, temporary bool) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	if _, exists := c.tables[name]; exists {
		return ErrTableExists
	}
	if c.viewSQL == nil {
		c.viewSQL = make(map[string]string)
	}
	if c.viewTemporary == nil {
		c.viewTemporary = make(map[string]bool)
	}
	oldQuery, existed := c.views[name]
	oldSQL := c.viewSQL[name]
	oldTemporary := c.viewTemporary[name]
	if strings.TrimSpace(sql) == "" {
		sql = createViewSQL(name, viewQuery)
	}
	c.views[name] = viewQuery
	c.viewSQL[name] = strings.TrimSpace(sql)
	c.viewTemporary[name] = temporary
	c.noteViewCreated(name, existed) // a replaced view keeps its time, as in MySQL
	if temporary && existed && !oldTemporary {
		if err := c.deleteCatalogDef("view:" + name); err != nil {
			return fmt.Errorf("failed to delete replaced view metadata %s: %w", name, err)
		}
	}
	if c.isCurrentTxnActive() {
		if existed {
			c.appendUndoEntry(undoEntry{
				action:        undoDropView,
				viewName:      name,
				viewQuery:     cloneSelectStmt(oldQuery),
				viewSQL:       oldSQL,
				viewTemporary: oldTemporary,
			})
		} else {
			c.appendUndoEntry(undoEntry{
				action:        undoCreateView,
				viewName:      name,
				viewSQL:       c.viewSQL[name],
				viewTemporary: temporary,
			})
		}
	}
	return nil
}

func (c *Catalog) GetView(name string) (*query.SelectStmt, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.getViewLocked(name)
}

// ListViewSQL returns persisted CREATE VIEW statements keyed by view name.
func (c *Catalog) ListViewSQL() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make(map[string]string, len(c.viewSQL))
	for name, sql := range c.viewSQL {
		if c.viewTemporary[name] {
			continue
		}
		out[name] = sql
	}
	return out
}

// getViewLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) getViewLocked(name string) (*query.SelectStmt, error) {
	view, exists := c.viewNamed(name) // a statement's CTE views too

	if !exists {
		return nil, ErrTableNotFound
	}
	return view, nil
}

func (c *Catalog) DropView(name string) (err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	defer func() {
		if err == nil {
			err = c.dropTriggersOnLocked(name)
		}
	}()
	if _, exists := c.views[name]; !exists {
		return ErrTableNotFound
	}
	temporary := c.viewTemporary[name]
	if !temporary {
		if err := c.deleteCatalogDef("view:" + name); err != nil {
			return fmt.Errorf("failed to delete view metadata %s: %w", name, err)
		}
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:        undoDropView,
			viewName:      name,
			viewQuery:     cloneSelectStmt(c.views[name]),
			viewSQL:       c.viewSQL[name],
			viewTemporary: temporary,
		})
	}
	delete(c.views, name)
	delete(c.viewSQL, name)
	delete(c.viewTemporary, name)
	delete(c.viewCreated, name)
	return nil
}

// noteViewCreated records now as a view's creation time, unless keep and
// it has one (TABLES.CREATE_TIME).
func (c *Catalog) noteViewCreated(name string, keep bool) {
	if c.viewCreated == nil {
		c.viewCreated = make(map[string]int64)
	}
	if _, ok := c.viewCreated[name]; ok && keep {
		return
	}
	c.viewCreated[name] = time.Now().Unix()
}

func (c *Catalog) HasTableOrView(name string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	_, tableExists := c.tables[name]
	_, viewExists := c.views[name]
	return tableExists || viewExists
}

func (c *Catalog) CreateTrigger(stmt *query.CreateTriggerStmt) error {
	return c.CreateTriggerSQL(stmt, "")
}

func (c *Catalog) CreateTriggerSQL(stmt *query.CreateTriggerStmt, sql string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	// Check if table or view exists
	_, tableExists := c.tables[stmt.Table]
	_, viewExists := c.views[stmt.Table]
	if !tableExists && !viewExists {
		return fmt.Errorf("table or view not found: %s", stmt.Table)
	}

	if _, exists := c.triggers[stmt.Name]; exists {
		return fmt.Errorf("Trigger already exists") //nolint:staticcheck // MySQL's message (1359)
	}
	var columns []ColumnDef
	if t := c.tables[stmt.Table]; t != nil {
		columns = t.Columns
	}
	if err := validateTriggerBody(stmt, columns); err != nil {
		return err
	}
	orderKey, err := c.newTriggerOrderKey(stmt)
	if err != nil {
		return err
	}
	if c.triggerSQL == nil {
		c.triggerSQL = make(map[string]string)
	}
	if strings.TrimSpace(sql) == "" {
		sql = createTriggerSQL(stmt)
	}
	stmt.RawSQL = strings.TrimSpace(sql)
	c.triggers[stmt.Name] = stmt
	c.triggerSQL[stmt.Name] = stmt.RawSQL
	if c.triggerCreated == nil {
		c.triggerCreated = make(map[string]int64)
	}
	c.triggerCreated[stmt.Name] = time.Now().UnixNano()
	c.setTriggerOrder(stmt, orderKey)
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:      undoCreateTrigger,
			triggerName: stmt.Name,
			triggerSQL:  stmt.RawSQL,
		})
	}
	return nil
}

func (c *Catalog) GetTrigger(name string) (*query.CreateTriggerStmt, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	trigger, exists := c.triggers[name]
	if !exists {
		return nil, fmt.Errorf("trigger %s not found", name)
	}
	return cloneCreateTriggerStmt(trigger), nil
}

// ListTriggerSQL returns persisted CREATE TRIGGER statements keyed by trigger name.
func (c *Catalog) ListTriggerSQL() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make(map[string]string, len(c.triggerSQL))
	for name, sql := range c.triggerSQL {
		out[name] = sql
	}
	return out
}

func (c *Catalog) DropTrigger(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	return c.dropTriggerLocked(name)
}

// dropTriggersOnLocked drops the triggers of a table or view being dropped,
// as MySQL does. They used to stay in the catalog; the next open then failed
// with "trigger ... references missing table or view".
func (c *Catalog) dropTriggersOnLocked(table string) error {
	var names []string
	for name, t := range c.triggers {
		if strings.EqualFold(t.Table, table) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		if err := c.dropTriggerLocked(name); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) dropTriggerLocked(name string) error {
	if _, exists := c.triggers[name]; !exists {
		return fmt.Errorf("trigger %s not found", name)
	}
	if err := c.deleteCatalogDef("trg:" + name); err != nil {
		return fmt.Errorf("failed to delete trigger metadata %s: %w", name, err)
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:      undoDropTrigger,
			triggerName: name,
			triggerStmt: cloneCreateTriggerStmt(c.triggers[name]),
			triggerSQL:  c.triggerSQL[name],
		})
	}
	delete(c.triggers, name)
	delete(c.triggerSQL, name)
	delete(c.triggerOrder, name)
	return nil
}

func (c *Catalog) GetTriggersForTable(tableName string, event string) []*query.CreateTriggerStmt {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.getTriggersForTableLocked(tableName, event)
}

// maxTriggerRecursionDepth bounds cascading/recursive trigger execution so a
// self-referential or mutually-recursive trigger returns an error instead of
// overflowing the goroutine stack (a fatal, unrecoverable crash). Matches
// SQLite's default recursive-trigger limit.
const maxTriggerRecursionDepth = 1000

// getTriggersForTableLocked is the lock-free internal version. Must be called with mu held.
func (c *Catalog) getTriggersForTableLocked(tableName string, event string) []*query.CreateTriggerStmt {
	var result []*query.CreateTriggerStmt
	for _, trigger := range c.triggers {
		if trigger.Table == tableName && (event == "" || trigger.Event == event) {
			result = append(result, cloneCreateTriggerStmt(trigger))
		}
	}
	// Triggers fire in their action order (creation order, or where
	// FOLLOWS/PRECEDES placed them), as in MySQL; names break ties.
	sort.Slice(result, func(i, j int) bool {
		oi, oj := c.triggerOrderKey(result[i].Name), c.triggerOrderKey(result[j].Name)
		if oi != oj {
			return oi < oj
		}
		return result[i].Name < result[j].Name
	})
	return result
}

func (c *Catalog) executeTriggers(ctx context.Context, tableName string, event string, timing string, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) error {
	triggers := c.getTriggersForTableLocked(tableName, event)
	for _, trigger := range triggers {
		if trigger.Time != timing {
			continue
		}
		if len(trigger.Body) == 0 {
			continue
		}

		// Evaluate WHEN condition if present
		if trigger.Condition != nil {
			resolvedCond := c.resolveTriggerExpr(trigger.Condition, newRow, oldRow, columns)
			result, err := evaluateExpression(c, nil, nil, resolvedCond, nil)
			if err != nil {
				// A WHEN condition that cannot be evaluated fails the
				// triggering statement, exactly like a body-statement error
				// below: silently skipping would drop the trigger's side
				// effects without a trace (the swallow class fixed for the
				// INSTEAD OF WHERE sites).
				return fmt.Errorf("trigger %s: %w", trigger.Name, err)
			}
			if result == nil {
				continue // NULL condition - skip trigger
			}
			if b, ok := result.(bool); ok && !b {
				continue // false condition - skip trigger
			}
			// For numeric results, 0 = false
			if f, ok := toFloat64(result); ok && f == 0 {
				continue
			}
		}

		if err := c.executeTriggerBody(withTriggerTable(ctx, trigger.Table), trigger.Name, trigger.SQLMode, trigger.Body, newRow, oldRow, columns); err != nil {
			return err
		}
	}
	return nil
}

func (c *Catalog) executeTriggerBody(ctx context.Context, triggerName string, sqlMode *string, body []query.Statement, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) error {
	// The body groups under the trigger's creation sql_mode.
	defer bindRoutineGroupMode(sqlMode)()
	// Bound recursion: a trigger body re-enters insert/update/deleteLocked,
	// which fire triggers again. Without this, a self-referential or
	// mutually-recursive trigger overflows the stack (fatal crash). The depth
	// travels in ctx: a counter on the catalog was shared by concurrent
	// statements (a data race, and their triggers added up).
	depth, _ := ctx.Value(triggerDepthKey{}).(int)
	if depth >= maxTriggerRecursionDepth {
		return fmt.Errorf("trigger recursion depth exceeded (%d) executing trigger %s", maxTriggerRecursionDepth, triggerName)
	}
	ctx = context.WithValue(ctx, triggerDepthKey{}, depth+1)

	ts := c.getCurrentTxn()
	createdTxn := false
	if ts == nil {
		ts = c.getTxnState()
		ts.txnActive = true
		c.registerGoroutineTxn(ts)
		createdTxn = true
	}

	undoStart := len(ts.undoLog)
	pendingStart := ts.pendingLen()
	finish := func() {
		if createdTxn {
			ts.txnActive = false
			c.unregisterGoroutineTxn()
			c.putTxnState(ts)
		}
	}

	if err := c.executeTriggerStatements(ctx, body, newRow, oldRow, columns); err != nil {
		rollbackErr := c.rollbackTriggerBodyEffects(ts, undoStart, pendingStart)
		finish()
		if rollbackErr != nil {
			return fmt.Errorf("trigger %s: %w; rollback failed: %v", triggerName, err, rollbackErr)
		}
		return fmt.Errorf("trigger %s: %w", triggerName, err)
	}

	if createdTxn {
		ts.undoLog = ts.undoLog[:0]
		ts.clearPending()
		ts.writtenTrees.Store(nil)
	}
	finish()
	return nil
}

func (c *Catalog) rollbackTriggerBodyEffects(ts *catalogTxnState, undoStart int, pendingStart int) error {
	var rollbackErr error
	for i := len(ts.undoLog) - 1; i >= undoStart; i-- {
		entry := ts.undoLog[i]
		if err := c.applyUndoEntry(entry, "trigger rollback"); err != nil && rollbackErr == nil {
			rollbackErr = err
		}
		rollbackErr = c.reverseIndexChanges(entry, "trigger rollback", rollbackErr)
	}
	ts.undoLog = ts.undoLog[:undoStart]
	ts.truncatePending(pendingStart)
	return rollbackErr
}

// triggerTablesKey holds, in a trigger body's context, the tables whose
// statements fired the triggers running: MySQL refuses a body that writes
// one of them (1442), in MySQL sessions (updateSetSequential); the
// embedded API keeps SQLite's recursive triggers, bounded by depth.
type triggerTablesKey struct{}

func withTriggerTable(ctx context.Context, table string) context.Context {
	if table == "" {
		return ctx
	}
	tables, _ := ctx.Value(triggerTablesKey{}).([]string)
	next := append(append([]string(nil), tables...), table)
	return context.WithValue(ctx, triggerTablesKey{}, next)
}

// triggerTableInUse is MySQL's 1442 for a trigger body statement writing
// a table a statement that fired the trigger uses.
func triggerTableInUse(ctx context.Context, table string) error {
	if !updateSetSequential() {
		return nil
	}
	tables, _ := ctx.Value(triggerTablesKey{}).([]string)
	for _, t := range tables {
		if strings.EqualFold(t, table) {
			return fmt.Errorf("Can't update table '%s' in stored function/trigger because it is already used by statement which invoked this stored function/trigger.", table) //nolint:staticcheck // MySQL's message (1442)
		}
	}
	return nil
}

func (c *Catalog) executeTriggerStatement(ctx context.Context, stmt query.Statement) error {
	var target string
	switch s := stmt.(type) {
	case *query.InsertStmt:
		target = s.Table
	case *query.UpdateStmt:
		target = s.Table
	case *query.DeleteStmt:
		target = s.Table
	}
	if err := triggerTableInUse(ctx, target); err != nil {
		return err
	}
	switch s := stmt.(type) {
	case *query.InsertStmt:
		_, _, err := c.insertLocked(ctx, s, nil)
		return err
	case *query.UpdateStmt:
		_, _, err := c.updateLocked(ctx, s, nil)
		return err
	case *query.DeleteStmt:
		_, _, err := c.deleteLocked(ctx, s, nil)
		return err
	default:
		return fmt.Errorf("unsupported trigger statement type: %T", stmt)
	}
}

func (c *Catalog) resolveTriggerRefs(stmt query.Statement, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) query.Statement {
	switch s := stmt.(type) {
	case *query.InsertStmt:
		resolved := *s
		resolved.Values = make([][]query.Expression, len(s.Values))
		for i, row := range s.Values {
			resolved.Values[i] = make([]query.Expression, len(row))
			for j, expr := range row {
				resolved.Values[i][j] = c.resolveTriggerExpr(expr, newRow, oldRow, columns)
			}
		}
		if s.Select != nil {
			resolved.Select = c.resolveTriggerQuery(s.Select, newRow, oldRow, columns)
		}
		return &resolved
	case *query.UpdateStmt:
		resolved := *s
		resolved.Set = make([]*query.SetClause, len(s.Set))
		for i, sc := range s.Set {
			newSc := *sc
			newSc.Value = c.resolveTriggerExpr(sc.Value, newRow, oldRow, columns)
			resolved.Set[i] = &newSc
		}
		if s.Where != nil {
			resolved.Where = c.resolveTriggerExpr(s.Where, newRow, oldRow, columns)
		}
		return &resolved
	case *query.DeleteStmt:
		resolved := *s
		if s.Where != nil {
			resolved.Where = c.resolveTriggerExpr(s.Where, newRow, oldRow, columns)
		}
		return &resolved
	}
	return stmt
}

// resolveTriggerQuery substitutes NEW.col and OLD.col in a subquery of a
// trigger statement (and in its nested subqueries) with the row's values.
// They were left as column references, which then matched the subquery's
// own column of that name: `(SELECT COUNT(*) FROM o WHERE o.cid =
// NEW.cid)` compared o.cid with itself and counted every row. Unqualified
// names stay the subquery's, as in MySQL.
func (c *Catalog) resolveTriggerQuery(q *query.SelectStmt, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) *query.SelectStmt {
	if q == nil || (newRow == nil && oldRow == nil) {
		return q
	}
	var row []interface{}
	var cols []ColumnDef
	for _, side := range []struct {
		name string
		vals []interface{}
	}{{"NEW", newRow}, {"OLD", oldRow}} {
		if side.vals == nil {
			continue
		}
		for i, col := range columns {
			if i >= len(side.vals) {
				break
			}
			col.sourceTbl = side.name
			cols = append(cols, col)
			row = append(row, side.vals[i])
		}
	}
	return resolveOuterRefsInQueryScoped(q, row, cols, nil)
}

func (c *Catalog) resolveTriggerExpr(expr query.Expression, newRow []interface{}, oldRow []interface{}, columns []ColumnDef) query.Expression {
	if expr == nil {
		return nil
	}
	switch e := expr.(type) {
	case *query.QualifiedIdentifier:
		tbl := toUpperFast(e.Table)
		if tbl == "NEW" && newRow != nil {
			for i, col := range columns {
				if strings.EqualFold(col.Name, e.Column) && i < len(newRow) {
					return columnValueLiteral(&columns[i], newRow[i])
				}
			}
		} else if tbl == "OLD" && oldRow != nil {
			for i, col := range columns {
				if strings.EqualFold(col.Name, e.Column) && i < len(oldRow) {
					return columnValueLiteral(&columns[i], oldRow[i])
				}
			}
		}
		return e
	case *query.BinaryExpr:
		return &query.BinaryExpr{
			Left:     c.resolveTriggerExpr(e.Left, newRow, oldRow, columns),
			Operator: e.Operator,
			Right:    c.resolveTriggerExpr(e.Right, newRow, oldRow, columns),
		}
	case *query.UnaryExpr:
		return &query.UnaryExpr{
			Operator: e.Operator,
			Expr:     c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns),
		}
	case *query.FunctionCall:
		newArgs := make([]query.Expression, len(e.Args))
		for i, arg := range e.Args {
			newArgs[i] = c.resolveTriggerExpr(arg, newRow, oldRow, columns)
		}
		newOrderBy := make([]*query.OrderByExpr, len(e.OrderBy))
		for i, ob := range e.OrderBy {
			if ob == nil {
				continue
			}
			copied := *ob
			copied.Expr = c.resolveTriggerExpr(ob.Expr, newRow, oldRow, columns)
			newOrderBy[i] = &copied
		}
		return &query.FunctionCall{Name: e.Name, Args: newArgs, Distinct: e.Distinct, OrderBy: newOrderBy, Filter: c.resolveTriggerExpr(e.Filter, newRow, oldRow, columns)}
	case *query.CaseExpr:
		newCase := &query.CaseExpr{}
		if e.Expr != nil {
			newCase.Expr = c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns)
		}
		newCase.Whens = make([]*query.WhenClause, len(e.Whens))
		for i, w := range e.Whens {
			newCase.Whens[i] = &query.WhenClause{
				Condition: c.resolveTriggerExpr(w.Condition, newRow, oldRow, columns),
				Result:    c.resolveTriggerExpr(w.Result, newRow, oldRow, columns),
			}
		}
		if e.Else != nil {
			newCase.Else = c.resolveTriggerExpr(e.Else, newRow, oldRow, columns)
		}
		return newCase
	case *query.BetweenExpr:
		return &query.BetweenExpr{
			Expr:  c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns),
			Lower: c.resolveTriggerExpr(e.Lower, newRow, oldRow, columns),
			Upper: c.resolveTriggerExpr(e.Upper, newRow, oldRow, columns),
			Not:   e.Not,
		}
	case *query.RowExpr:
		return query.MapRow(e, func(x query.Expression) query.Expression {
			return c.resolveTriggerExpr(x, newRow, oldRow, columns)
		})
	case *query.InExpr:
		newList := make([]query.Expression, len(e.List))
		for i, v := range e.List {
			newList[i] = c.resolveTriggerExpr(v, newRow, oldRow, columns)
		}
		return &query.InExpr{
			Expr:     c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns),
			List:     newList,
			Not:      e.Not,
			Subquery: c.resolveTriggerQuery(e.Subquery, newRow, oldRow, columns),
			Compare:  e.Compare,
			All:      e.All,
		}
	case *query.SubqueryExpr:
		return &query.SubqueryExpr{Query: c.resolveTriggerQuery(e.Query, newRow, oldRow, columns)}
	case *query.ExistsExpr:
		return &query.ExistsExpr{Subquery: c.resolveTriggerQuery(e.Subquery, newRow, oldRow, columns), Not: e.Not}
	case *query.IsNullExpr:
		return &query.IsNullExpr{
			Expr: c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns),
			Not:  e.Not,
		}
	case *query.CastExpr:
		cp := *e
		cp.Expr = c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns)
		return &cp
	case *query.LikeExpr:
		return &query.LikeExpr{
			Expr:    c.resolveTriggerExpr(e.Expr, newRow, oldRow, columns),
			Pattern: c.resolveTriggerExpr(e.Pattern, newRow, oldRow, columns),
			Not:     e.Not,
		}
	}
	return expr
}

func (c *Catalog) CreateProcedure(stmt *query.CreateProcedureStmt) error {
	return c.CreateProcedureSQL(stmt, "")
}

func (c *Catalog) CreateProcedureSQL(stmt *query.CreateProcedureStmt, sql string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	key := RoutineKey(stmt.Name, stmt.IsFunction)
	if _, exists := c.procedures[c.procedureKeyLocked(key)]; exists {
		if stmt.IsFunction {
			return fmt.Errorf("FUNCTION %s already exists", stmt.Name)
		}
		return fmt.Errorf("PROCEDURE %s already exists", stmt.Name) //nolint:staticcheck // MySQL's message (1304)
	}
	if c.procedureSQL == nil {
		c.procedureSQL = make(map[string]string)
	}
	if strings.TrimSpace(sql) == "" {
		sql = createProcedureSQL(stmt)
	}
	stmt.RawSQL = strings.TrimSpace(sql)
	c.procedures[key] = stmt
	c.procedureSQL[key] = stmt.RawSQL
	if c.routineCreated == nil {
		c.routineCreated = make(map[string]int64)
	}
	c.routineCreated[key] = time.Now().Unix()
	c.refreshStoredFunctions()
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:        undoCreateProcedure,
			procedureName: key,
			procedureSQL:  stmt.RawSQL,
		})
	}
	return nil
}

// RoutineKey is the key of a procedure (its name) or a stored function
// ("function:" and its lower-case name, as function names are
// case-insensitive and live apart from procedures) in the catalog's
// routine maps and persisted definitions ("proc:" + key).
func RoutineKey(name string, isFunction bool) string {
	if isFunction {
		return "function:" + strings.ToLower(name)
	}
	return name
}

// refreshStoredFunctions republishes the stored functions for lock-free
// lookups from expression evaluation (storedFunction). Callers hold c.mu
// exclusively.
func (c *Catalog) refreshStoredFunctions() {
	fns := make(map[string]*query.CreateProcedureStmt)
	for key, stmt := range c.procedures {
		if stmt != nil && stmt.IsFunction {
			fns[strings.TrimPrefix(key, "function:")] = stmt
		}
	}
	c.storedFunctions.Store(&fns)
}

// storedFunction returns the stored function named name, or nil.
func (c *Catalog) storedFunction(name string) *query.CreateProcedureStmt {
	m := c.storedFunctions.Load()
	if m == nil {
		return nil
	}
	return (*m)[strings.ToLower(name)]
}

// StoredFunctionReturnType is the declared RETURNS type of the stored
// function named name ("" when there is none): its results have that type,
// so RETURNS DECIMAL(10,2) prints 0.50 as in MySQL.
func (c *Catalog) StoredFunctionReturnType(name string) string {
	if _, builtin := scalarFunctionHandlers[strings.ToUpper(name)]; builtin {
		return ""
	}
	if fn := c.storedFunction(name); fn != nil {
		return fn.ReturnType
	}
	return ""
}

func (c *Catalog) GetProcedure(name string) (*query.CreateProcedureStmt, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	proc, exists := c.procedures[c.procedureKeyLocked(name)]
	if !exists {
		return nil, fmt.Errorf("procedure %s not found", name)
	}
	return cloneCreateProcedureStmt(proc), nil
}

// ListProcedureSQL returns persisted CREATE PROCEDURE statements keyed by procedure name.
func (c *Catalog) ListProcedureSQL() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make(map[string]string, len(c.procedureSQL))
	for name, sql := range c.procedureSQL {
		out[name] = sql
	}
	return out
}

// procedureKeyLocked is the key of the routine named name, compared
// case-insensitively as MySQL compares routine names (procedures are
// keyed by the name they were created with); name itself when none is.
func (c *Catalog) procedureKeyLocked(name string) string {
	if _, ok := c.procedures[name]; ok {
		return name
	}
	for k := range c.procedures {
		if strings.EqualFold(k, name) {
			return k
		}
	}
	return name
}

func (c *Catalog) DropProcedure(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	name = c.procedureKeyLocked(name)
	if _, exists := c.procedures[name]; !exists {
		if fn, ok := strings.CutPrefix(name, "function:"); ok {
			return fmt.Errorf("FUNCTION %s does not exist", fn)
		}
		return fmt.Errorf("procedure %s not found", name)
	}
	defer c.refreshStoredFunctions()
	if err := c.deleteCatalogDef("proc:" + name); err != nil {
		return fmt.Errorf("failed to delete procedure metadata %s: %w", name, err)
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:        undoDropProcedure,
			procedureName: name,
			procedureStmt: cloneCreateProcedureStmt(c.procedures[name]),
			procedureSQL:  c.procedureSQL[name],
		})
	}
	delete(c.procedures, name)
	delete(c.procedureSQL, name)
	return nil
}

func (c *Catalog) GetTableStats(tableName string) (*StatsTableStats, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	stats, exists := c.stats[tableName]
	if !exists {
		return nil, fmt.Errorf("no statistics for table %s", tableName)
	}
	return cloneTableStats(stats), nil
}

// HasInsteadOfTrigger reports whether a table or view has an INSTEAD OF
// trigger for event (INSERT, UPDATE or DELETE).
func (c *Catalog) HasInsteadOfTrigger(name, event string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.findInsteadOfTrigger(name, event) != nil
}

// findInsteadOfTrigger finds an INSTEAD OF trigger for a table/view and event
func (c *Catalog) findInsteadOfTrigger(tableName string, event string) *query.CreateTriggerStmt {
	for _, trigger := range c.triggers {
		if trigger.Table == tableName && trigger.Event == event && trigger.Time == "INSTEAD OF" {
			return trigger
		}
	}
	return nil
}

// getColumnsForTableOrView returns column definitions for a table or view
func (c *Catalog) getColumnsForTableOrView(name string) []ColumnDef {
	// Try table first
	if table, err := c.getTableLocked(name); err == nil {
		return table.Columns
	}
	// Try view
	if view, err := c.getViewLocked(name); err == nil {
		// Get column names from view's SELECT
		cols := make([]ColumnDef, len(view.Columns))
		for i, col := range view.Columns {
			colName := ""
			switch c := col.(type) {
			case *query.Identifier:
				colName = c.Name
			case *query.AliasExpr:
				if c.Alias != "" {
					colName = c.Alias
				} else if id, ok := c.Expr.(*query.Identifier); ok {
					colName = id.Name
				}
			case *query.QualifiedIdentifier:
				colName = c.Column
			}
			if colName == "" {
				colName = "column_" + strconv.Itoa(i)
			}
			cols[i] = ColumnDef{Name: colName, Type: "TEXT"}
		}
		return cols
	}
	return nil
}

// executeInsteadOfTrigger executes an INSTEAD OF trigger for an INSERT statement
func (c *Catalog) executeInsteadOfTrigger(ctx context.Context, trigger *query.CreateTriggerStmt, stmt *query.InsertStmt, args []interface{}) (int64, int64, error) {
	// For each row being inserted, execute the trigger body
	rowsAffected := int64(0)

	// Get columns for resolving NEW. references
	columns := c.getColumnsForTableOrView(stmt.Table)

	valueRows := stmt.Values
	if stmt.Select != nil {
		// Handle INSERT...SELECT
		_, selectRows, err := c.selectLocked(stmt.Select, args)
		if err != nil {
			return 0, 0, fmt.Errorf("INSERT...SELECT failed: %w", err)
		}
		// Convert select results to expression rows
		valueRows = make([][]query.Expression, len(selectRows))
		for i, row := range selectRows {
			exprRow := make([]query.Expression, len(row))
			for j, val := range row {
				switch v := val.(type) {
				case nil:
					exprRow[j] = &query.NullLiteral{}
				case string:
					exprRow[j] = &query.StringLiteral{Value: v}
				case float64:
					exprRow[j] = &query.NumberLiteral{Value: v}
				case int64:
					exprRow[j] = &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatInt(int64(v), 10)}
				case int:
					exprRow[j] = &query.NumberLiteral{Value: float64(v), Raw: strconv.FormatInt(int64(v), 10)}
				case bool:
					exprRow[j] = &query.BooleanLiteral{Value: v}
				default:
					exprRow[j] = &query.StringLiteral{Value: fmt.Sprintf("%v", v)}
				}
			}
			valueRows[i] = exprRow
		}
	}

	for _, valueRow := range valueRows {
		// Build the NEW row from the insert values
		newRow := make([]interface{}, len(valueRow))
		for i, expr := range valueRow {
			val, err := evaluateExpression(c, nil, nil, expr, args)
			if err != nil {
				// Mirror buildInsertRow: a VALUES expression that fails to
				// evaluate must fail the statement, not silently fire the
				// trigger with a NULL-filled NEW row.
				colName := ""
				if i < len(columns) {
					colName = columns[i].Name
				}
				if colName == "" {
					colName = fmt.Sprintf("%d", i+1)
				}
				return 0, 0, fmt.Errorf("failed to evaluate value for column '%s': %w", colName, err)
			}
			newRow[i] = val
		}

		if err := c.executeTriggerBody(ctx, trigger.Name, trigger.SQLMode, trigger.Body, newRow, nil, columns); err != nil {
			return 0, 0, fmt.Errorf("INSTEAD OF INSERT trigger failed: %w", err)
		}
		rowsAffected++
	}

	return 0, rowsAffected, nil
}

// executeInsteadOfUpdateTrigger executes an INSTEAD OF UPDATE trigger
func (c *Catalog) executeInsteadOfUpdateTrigger(ctx context.Context, trigger *query.CreateTriggerStmt, stmt *query.UpdateStmt, args []interface{}) (int64, int64, error) {
	rowsAffected := int64(0)

	// Get columns for the view/table
	columns := c.getColumnsForTableOrView(stmt.Table)

	// Get rows from the view/table
	var rows [][]interface{}
	if view, err := c.getViewLocked(stmt.Table); err == nil {
		// It's a view - execute the view's SELECT
		_, viewRows, err := c.selectLocked(view, args)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to execute view for INSTEAD OF UPDATE: %w", err)
		}
		rows = viewRows
	} else {
		// It's a table - scan it
		tree, exists := c.tableTrees[stmt.Table]
		if !exists {
			return 0, 0, fmt.Errorf("table not found: %s", stmt.Table)
		}
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to scan for INSTEAD OF UPDATE: %w", err)
		}
		defer iter.Close()
		for iter.HasNext() {
			_, valueData, err := iter.Next()
			if err != nil {
				return 0, 0, fmt.Errorf("failed to read row for INSTEAD OF UPDATE: %w", err)
			}
			row, err := decodeRow(valueData, len(columns))
			if err != nil {
				return 0, 0, fmt.Errorf("failed to decode row for INSTEAD OF UPDATE on %s: %w", stmt.Table, err)
			}
			rows = append(rows, row)
		}
	}

	// Process each row
	for _, row := range rows {
		// Check WHERE clause
		if stmt.Where != nil {
			matched, err := evaluateWhere(c, row, columns, stmt.Where, args)
			if err != nil {
				return 0, 0, fmt.Errorf("WHERE evaluation error: %w", err)
			}
			if !matched {
				continue
			}
		}

		// Build NEW row with updated values
		newRow := make([]interface{}, len(row))
		copy(newRow, row)
		for _, setClause := range stmt.Set {
			for i, col := range columns {
				if strings.EqualFold(col.Name, setClause.Column) && i < len(newRow) {
					val, err := evaluateExpression(c, row, columns, setClause.Value, args)
					if err != nil {
						// Mirror the main UPDATE path: a SET expression that
						// fails to evaluate must fail the statement, not
						// silently fire the trigger with a NULL-filled NEW row.
						return 0, 0, fmt.Errorf("failed to evaluate SET expression for column '%s': %w", setClause.Column, err)
					}
					newRow[i] = val
					break
				}
			}
		}

		if err := c.executeTriggerBody(ctx, trigger.Name, trigger.SQLMode, trigger.Body, newRow, row, columns); err != nil {
			return 0, 0, fmt.Errorf("INSTEAD OF UPDATE trigger failed: %w", err)
		}
		rowsAffected++
	}

	return 0, rowsAffected, nil
}

// executeInsteadOfDeleteTrigger executes an INSTEAD OF DELETE trigger
func (c *Catalog) executeInsteadOfDeleteTrigger(ctx context.Context, trigger *query.CreateTriggerStmt, stmt *query.DeleteStmt, args []interface{}) (int64, int64, error) {
	rowsAffected := int64(0)

	// Get columns for the view/table
	columns := c.getColumnsForTableOrView(stmt.Table)

	// Get rows from the view/table
	var rows [][]interface{}
	if view, err := c.getViewLocked(stmt.Table); err == nil {
		// It's a view - execute the view's SELECT
		_, viewRows, err := c.selectLocked(view, args)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to execute view for INSTEAD OF DELETE: %w", err)
		}
		rows = viewRows
	} else {
		// It's a table - scan it
		tree, exists := c.tableTrees[stmt.Table]
		if !exists {
			return 0, 0, fmt.Errorf("table not found: %s", stmt.Table)
		}
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return 0, 0, fmt.Errorf("failed to scan for INSTEAD OF DELETE: %w", err)
		}
		defer iter.Close()
		for iter.HasNext() {
			_, valueData, err := iter.Next()
			if err != nil {
				return 0, 0, fmt.Errorf("failed to read row for INSTEAD OF DELETE: %w", err)
			}
			row, err := decodeRow(valueData, len(columns))
			if err != nil {
				return 0, 0, fmt.Errorf("failed to decode row for INSTEAD OF DELETE on %s: %w", stmt.Table, err)
			}
			rows = append(rows, row)
		}
	}

	// Process each row
	for _, row := range rows {
		// Check WHERE clause
		if stmt.Where != nil {
			matched, err := evaluateWhere(c, row, columns, stmt.Where, args)
			if err != nil {
				return 0, 0, fmt.Errorf("WHERE evaluation error: %w", err)
			}
			if !matched {
				continue
			}
		}

		if err := c.executeTriggerBody(ctx, trigger.Name, trigger.SQLMode, trigger.Body, nil, row, columns); err != nil {
			return 0, 0, fmt.Errorf("INSTEAD OF DELETE trigger failed: %w", err)
		}
		rowsAffected++
	}

	return 0, rowsAffected, nil
}

// SetAutoIncrementStart makes the table's next generated AUTO_INCREMENT
// value at least next (MySQL's AUTO_INCREMENT=n table option).
func (c *Catalog) SetAutoIncrementStart(tableName string, next int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	table, ok := c.tables[tableName]
	if !ok {
		return ErrTableNotFound
	}
	if atomic.LoadInt64(&table.AutoIncSeq) < next-1 {
		atomic.StoreInt64(&table.AutoIncSeq, next-1)
	}
	return nil
}

// SetTableOptions applies ALTER TABLE's DEFAULT CHARSET / COLLATE and
// COMMENT table options: the collation becomes the table's default (text
// columns added or modified later without their own take it; existing
// columns keep theirs, as in MySQL), and the comment replaces the table's.
// collation "" and comment nil leave them unchanged.
func (c *Catalog) SetTableOptions(tableName, collation string, comment *string, options map[string]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	table, ok := c.tables[tableName]
	if !ok {
		return ErrTableNotFound
	}
	oldCollation, oldComment, oldForeign := table.Collation, table.Comment, table.ForeignCharset
	var saved *savedTableOptions
	if len(options) > 0 {
		saved = &savedTableOptions{rowFormat: table.RowFormat, options: cloneTableOptions(table.Options)}
	}
	if collation != "" {
		table.Collation = normalizeCollation(collation)
		table.ForeignCharset = foreignCollation(collation)
	}
	if comment != nil {
		table.Comment = *comment
	}
	if saved != nil {
		if rf, ok := options["ROW_FORMAT"]; ok {
			table.RowFormat = rf
		}
		table.Options = setTableOptions(table.Options, options)
	}
	if err := c.storeTableDef(table); err != nil {
		table.Collation, table.Comment, table.ForeignCharset = oldCollation, oldComment, oldForeign
		if saved != nil {
			table.RowFormat, table.Options = saved.rowFormat, saved.options
		}
		return err
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:          undoAlterTableOptions,
			tableName:       tableName,
			oldCollation:    oldCollation,
			oldComment:      oldComment,
			oldTableOptions: saved,
		})
	}
	return nil
}

// implicitColumnDefault is the value MySQL gives existing rows for a new
// NOT NULL column without a DEFAULT: zero, the empty string, a zero date
// or time, or JSON null.
func implicitColumnDefault(col *ColumnDef) interface{} {
	if values := enumValues(col.SQLType); len(values) > 0 {
		return values[0] // an ENUM's first member, as MySQL fills ADD COLUMN rows
	}
	switch col.Type {
	case "INTEGER":
		return int64(0)
	case "REAL":
		return float64(0)
	case "JSON":
		return "null"
	}
	base := strings.ToUpper(col.SQLType)
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	switch base {
	case "DATE":
		return "0000-00-00"
	case "DATETIME", "TIMESTAMP":
		return "0000-00-00 00:00:00"
	case "TIME":
		return "00:00:00"
	case "YEAR":
		return int64(0)
	}
	return ""
}

// RestartAutoIncrement sets a table's AUTO_INCREMENT back to 1 after
// TRUNCATE, when the table holds no live rows and no transaction has
// buffered writes to it. A table without a primary key keeps its row ids
// past the existing (deleted) rows' keys.
func (c *Catalog) RestartAutoIncrement(tableName string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	table, ok := c.tables[tableName]
	if !ok || c.pendingWritesToTableLocked(tableName) {
		return
	}
	var maxRowID int64
	for _, tree := range c.tableDataTreesLocked(table) {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return
		}
		for iter.HasNext() {
			key, value, err := iter.Next()
			if err != nil {
				iter.Close()
				return
			}
			if _, live, err := decodeLiveRow(value, len(table.Columns)); err != nil || live {
				iter.Close()
				return
			}
			if len(table.PrimaryKey) == 0 {
				if n, err := strconv.ParseInt(strings.TrimLeft(string(key), "0"), 10, 64); err == nil && n > maxRowID {
					maxRowID = n
				}
			}
		}
		iter.Close()
	}
	atomic.StoreInt64(&table.AutoIncSeq, maxRowID)
}

// RenameIndex renames table's index oldName to newName (ALTER TABLE ...
// RENAME INDEX), in the catalog and its stored definition; ROLLBACK
// restores the old name. Buffered writes name the indexes they update, so
// it is refused while a transaction has buffered writes to the table.
func (c *Catalog) RenameIndex(table, oldName, newName string) error {
	return c.RenameIndexAs(table, oldName, newName, "")
}

// RenameIndexAs is RenameIndex giving the index keyName as its name within
// the table (IndexDef.KeyName) when it differs from newName.
func (c *Catalog) RenameIndexAs(table, oldName, newName, keyName string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	def, ok := c.indexes[oldName]
	if !ok || !strings.EqualFold(def.TableName, table) || def.Hidden {
		return fmt.Errorf("Key '%s' doesn't exist in table '%s'", oldName, table) //nolint:staticcheck // MySQL's message (1176)
	}
	// Distinct catalog names may still refer to the same SQL name.
	display := keyName
	if display == "" {
		display = newName
	}
	for _, other := range c.indexes {
		if other != def && !other.Hidden && strings.EqualFold(other.TableName, table) && strings.EqualFold(other.DisplayName(), display) {
			return fmt.Errorf("Duplicate key name '%s'", display) //nolint:staticcheck // MySQL's message (1061)
		}
	}
	if oldName == newName {
		if c.isCurrentTxnActive() {
			before := *def
			c.appendUndoEntry(undoEntry{action: undoIndexAttributes, indexDef: &before})
		}
		def.KeyName = ""
		if keyName != newName {
			def.KeyName = keyName
		}
		return c.storeIndexDef(def)
	}
	if _, taken := c.indexes[newName]; taken {
		return fmt.Errorf("Duplicate key name '%s'", newName) //nolint:staticcheck // MySQL's message (1061)
	}
	if c.pendingWritesToTableLocked(def.TableName) {
		return fmt.Errorf("cannot rename index %s: a transaction has uncommitted writes to table %s", oldName, table)
	}
	tree := c.indexTrees[oldName]
	before := *def
	if err := c.deleteIndexDef(oldName, def); err != nil {
		return fmt.Errorf("failed to rename index %s: %w", oldName, err)
	}
	def.Name = newName
	def.KeyName = ""
	if keyName != newName {
		def.KeyName = keyName
	}
	if err := c.storeIndexDef(def); err != nil {
		def.Name, def.KeyName = oldName, before.KeyName
		_ = c.storeIndexDef(def)
		return fmt.Errorf("failed to rename index %s: %w", oldName, err)
	}
	delete(c.indexes, oldName)
	c.indexes[newName] = def
	if tree != nil {
		delete(c.indexTrees, oldName)
		c.indexTrees[newName] = tree
	}
	if c.isCurrentTxnActive() {
		// Undone in reverse: the new name goes, the old one comes back.
		c.appendUndoEntry(undoEntry{action: undoDropIndex, indexName: oldName, indexDef: &before, indexTree: tree})
		c.appendUndoEntry(undoEntry{action: undoCreateIndex, indexName: newName, tableName: def.TableName})
	}
	return nil
}

// triggerDepthKey carries the trigger recursion depth of a statement.
type triggerDepthKey struct{}

// unnamedTableCheck returns the position in t.Checks of the unnamed
// table-level CHECK that tableChecks names name.
func unnamedTableCheck(t *TableDef, name string) (int, bool) {
	names := tableChecks(t)
	k := 0
	for _, col := range t.Columns {
		if declaredCheck(col) != "" {
			k++
		}
	}
	for j, chk := range t.Checks {
		if k+j < len(names) && chk.Name == "" && strings.EqualFold(names[k+j].name, name) {
			return j, true
		}
	}
	return 0, false
}

// freezeCheckNames gives every unnamed CHECK of t the name tableChecks
// gives it now, so removing one does not renumber the others.
func freezeCheckNames(t *TableDef) {
	names := tableChecks(t)
	k := 0
	for i := range t.Columns {
		if declaredCheck(t.Columns[i]) != "" {
			if t.Columns[i].CheckName == "" && k < len(names) {
				t.Columns[i].CheckName = names[k].name
			}
			k++
		}
	}
	for j := range t.Checks {
		if t.Checks[j].Name == "" && k < len(names) {
			t.Checks[j].Name = names[k].name
		}
		k++
	}
}

func containsInt(list []int, v int) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// triggerOrderKey is the key triggers of one table, timing and event fire
// in: the order FOLLOWS/PRECEDES gave, else the creation time.
func (c *Catalog) triggerOrderKey(name string) int64 {
	if k, ok := c.triggerOrder[name]; ok {
		return k
	}
	return c.triggerCreated[name]
}

// newTriggerOrderKey places a new trigger among the triggers of its table,
// timing and event: last, or next to the trigger FOLLOWS/PRECEDES names
// (3011 when there is no such trigger of that timing and event).
func (c *Catalog) newTriggerOrderKey(stmt *query.CreateTriggerStmt) (int64, error) {
	now := time.Now().UnixNano()
	if stmt.Order == "" {
		return now, nil
	}
	var group []string
	for name, t := range c.triggers {
		if strings.EqualFold(t.Table, stmt.Table) && strings.EqualFold(t.Time, stmt.Time) && strings.EqualFold(t.Event, stmt.Event) {
			group = append(group, name)
		}
	}
	sort.Slice(group, func(i, j int) bool {
		oi, oj := c.triggerOrderKey(group[i]), c.triggerOrderKey(group[j])
		if oi != oj {
			return oi < oj
		}
		return group[i] < group[j]
	})
	at := -1
	for i, name := range group {
		if strings.EqualFold(name, stmt.OrderTrigger) {
			at = i
		}
	}
	if at < 0 {
		return 0, fmt.Errorf("Referenced trigger '%s' for the given action time and event type does not exist.", stmt.OrderTrigger) //nolint:staticcheck // MySQL's message (3011)
	}
	// Space the group's keys out so there is room next to every trigger.
	const gap = int64(1) << 20
	for i, name := range group {
		if c.triggerOrder == nil {
			c.triggerOrder = make(map[string]int64)
		}
		c.triggerOrder[name] = int64(i+1) * gap * 2
	}
	k := c.triggerOrder[group[at]]
	if stmt.Order == "FOLLOWS" {
		return k + gap, nil
	}
	return k - gap, nil
}

// setTriggerOrder records a trigger's order key. Triggers created without
// FOLLOWS/PRECEDES in a group that holds none keep their creation time.
func (c *Catalog) setTriggerOrder(stmt *query.CreateTriggerStmt, key int64) {
	if stmt.Order == "" {
		ordered := false
		for name, t := range c.triggers {
			if _, ok := c.triggerOrder[name]; ok && name != stmt.Name && strings.EqualFold(t.Table, stmt.Table) &&
				strings.EqualFold(t.Time, stmt.Time) && strings.EqualFold(t.Event, stmt.Event) {
				ordered = true
				if k := c.triggerOrder[name]; k >= key {
					key = k + 1<<21
				}
			}
		}
		if !ordered {
			return
		}
	}
	if c.triggerOrder == nil {
		c.triggerOrder = make(map[string]int64)
	}
	c.triggerOrder[stmt.Name] = key
}

// storedTableCollation is table's default collation as the catalog keeps
// it, else the catalog's default (validateDeclaredTypeIn's listCollation).
func (c *Catalog) storedTableCollation(table string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if t := c.tables[table]; t != nil && t.Collation != "" {
		return t.Collation
	}
	return c.defaultCollation
}
