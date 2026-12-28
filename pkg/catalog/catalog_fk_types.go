package catalog

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// fkColumnType is a column's type as InnoDB compares the two sides of a
// foreign key: integers by size and sign, strings by collation, the other
// types by kind (DATETIME and TIMESTAMP are one kind, lengths and
// fractional digits do not count).
type fkColumnType struct {
	kind      string
	size      int
	unsigned  bool
	collation string
}

// fkTypeOf reads col's declared type; false when it has none (tables from
// before SQLType was kept) or its kind is not compared.
func fkTypeOf(t *TableDef, col *ColumnDef) (fkColumnType, bool) {
	decl := strings.ToUpper(strings.TrimSpace(col.SQLType))
	if decl == "" {
		return fkColumnType{}, false
	}
	base := decl
	if i := strings.IndexAny(base, "( "); i >= 0 {
		base = base[:i]
	}
	out := fkColumnType{unsigned: strings.Contains(decl, " UNSIGNED")}
	switch base {
	case "TINYINT", "BOOL", "BOOLEAN":
		out.kind, out.size = "int", 1
	case "SMALLINT":
		out.kind, out.size = "int", 2
	case "MEDIUMINT":
		out.kind, out.size = "int", 3
	case "INT", "INTEGER":
		out.kind, out.size = "int", 4
	case "BIGINT":
		out.kind, out.size = "int", 8
	case "SERIAL":
		out.kind, out.size, out.unsigned = "int", 8, true
	case "DECIMAL", "NUMERIC", "DEC", "FIXED":
		out.kind = "decimal"
	case "FLOAT":
		out.kind = "float"
		// FLOAT(p) with p > 24 is a DOUBLE; FLOAT(M,D) stays single.
		if open := strings.IndexByte(decl, '('); open >= 0 {
			if end := strings.IndexByte(decl[open:], ')'); end > 0 {
				arg := decl[open+1 : open+end]
				if p, err := strconv.Atoi(strings.TrimSpace(arg)); err == nil && p > 24 {
					out.kind = "double"
				}
			}
		}
	case "DOUBLE", "REAL":
		out.kind = "double"
	case "CHAR", "VARCHAR", "CHARACTER":
		out.kind = "string"
		out.collation = fkCollation(t, col)
	case "ENUM":
		out.kind = "enum"
	case "SET":
		out.kind = "set"
	case "BINARY", "VARBINARY":
		out.kind = "binary"
	case "DATE":
		out.kind = "date"
	case "DATETIME", "TIMESTAMP":
		out.kind = "datetime"
	case "TIME":
		out.kind = "time"
	case "YEAR":
		out.kind = "year"
	case "BIT":
		out.kind = "bit"
	default:
		return fkColumnType{}, false
	}
	if out.kind != "int" {
		out.unsigned = false
	}
	return out, true
}

// fkCollation is the collation a text column compares with: its own, else
// its table's default, else the byte-wise default.
func fkCollation(t *TableDef, col *ColumnDef) string {
	coll := col.Collation
	if coll == "" {
		coll = t.Collation
	}
	coll = strings.ToLower(normalizeCollation(coll))
	if coll == "" {
		coll = strings.ToLower(DefaultCollation)
	}
	return coll
}

// foreignKeyTypesError returns MySQL's 3780 when a column pair of fk
// (declared on child, referencing parent) has types InnoDB cannot compare;
// nil when parent is unknown or a type is not declared.
func foreignKeyTypesError(child *TableDef, fk ForeignKeyDef, name string, parent *TableDef) error {
	if updateSetSequential() && (child.Partition != nil || (parent != nil && parent.Partition != nil)) {
		return errForeignKeyPartitioned // InnoDB's partitioned tables take no foreign keys
	}
	if parent == nil || len(fk.Columns) != len(fk.ReferencedColumns) {
		return nil
	}
	for i, colName := range fk.Columns {
		col := columnByName(child, colName)
		ref := columnByName(parent, fk.ReferencedColumns[i])
		if col == nil || ref == nil {
			continue
		}
		a, okA := fkTypeOf(child, col)
		b, okB := fkTypeOf(parent, ref)
		if !okA || !okB || a == b {
			continue
		}
		return fmt.Errorf("Referencing column '%s' and referenced column '%s' in foreign key constraint '%s' are incompatible.", col.Name, ref.Name, name) //nolint:staticcheck // MySQL's message (3780)
	}
	return nil
}

// foreignKeySetNullError returns MySQL's 1830 when fk (declared on child,
// named name) sets its columns to NULL on DELETE or UPDATE but one of them
// is NOT NULL (CREATE TABLE, ADD FOREIGN KEY, MODIFY/CHANGE); MySQL checks
// it before the types (3780).
func foreignKeySetNullError(child *TableDef, fk ForeignKeyDef, name string) error {
	if !strings.EqualFold(fk.OnDelete, "SET NULL") && !strings.EqualFold(fk.OnUpdate, "SET NULL") {
		return nil
	}
	for _, colName := range fk.Columns {
		if col := columnByName(child, colName); col != nil && (col.NotNull || col.PrimaryKey) {
			return fmt.Errorf("Column '%s' cannot be NOT NULL: needed in a foreign key constraint '%s' SET NULL", col.Name, name) //nolint:staticcheck // MySQL's message (1830)
		}
	}
	return nil
}

// storedGeneratedForeignKeyError is MySQL's 1215 for a foreign key whose
// action changes its columns (ON DELETE or ON UPDATE CASCADE, SET NULL or
// SET DEFAULT) when a STORED generated column of child reads one of them:
// InnoDB cannot recompute the stored value from a cascaded change. Checked
// at CREATE TABLE, ADD FOREIGN KEY and when such a column is added.
func storedGeneratedForeignKeyError(child *TableDef, fk ForeignKeyDef) error {
	changes := func(action string) bool {
		switch strings.ToUpper(action) {
		case "CASCADE", "SET NULL", "SET DEFAULT":
			return true
		}
		return false
	}
	if !changes(fk.OnDelete) && !changes(fk.OnUpdate) {
		return nil
	}
	for i := range child.Columns {
		gen := &child.Columns[i]
		if gen.generatedExpr == nil || !strings.EqualFold(gen.GeneratedKind, "STORED") {
			continue
		}
		for _, colName := range fk.Columns {
			if expressionReadsColumn(gen.generatedExpr, colName) {
				return errors.New("Cannot add foreign key constraint") //nolint:staticcheck // MySQL's message (1215)
			}
		}
	}
	return nil
}

// foreignKeyParentLocked is the table fk references (child itself for a
// self-reference), nil when it does not exist (FOREIGN_KEY_CHECKS=0).
func (c *Catalog) foreignKeyParentLocked(child *TableDef, fk ForeignKeyDef) *TableDef {
	if strings.EqualFold(fk.ReferencedTable, child.Name) {
		return child
	}
	if parent, err := c.getTableLocked(fk.ReferencedTable); err == nil {
		return parent
	}
	return nil
}

// foreignKeyTypesAfterChangeLocked checks the foreign keys a changed
// column of table takes part in, on either side, with table's new
// definition (MODIFY/CHANGE), as MySQL refuses a type the other side
// cannot be compared with (3780).
func (c *Catalog) foreignKeyTypesAfterChangeLocked(table *TableDef, column string) error {
	for _, nfk := range foreignKeysByName(table) {
		fk := nfk.fk
		if !containsFold(fk.Columns, column) && !(strings.EqualFold(fk.ReferencedTable, table.Name) && containsFold(fk.ReferencedColumns, column)) {
			continue
		}
		if containsFold(fk.Columns, column) {
			if err := foreignKeySetNullError(table, fk, nfk.name); err != nil {
				return err
			}
		}
		if err := foreignKeyTypesError(table, fk, nfk.name, c.foreignKeyParentLocked(table, fk)); err != nil {
			return err
		}
	}
	for _, name := range c.tableNamesInKeyOrderLocked() {
		child := c.tables[name]
		if strings.EqualFold(child.Name, table.Name) {
			continue
		}
		for _, nfk := range foreignKeysByName(child) {
			fk := nfk.fk
			if !strings.EqualFold(fk.ReferencedTable, table.Name) || !containsFold(fk.ReferencedColumns, column) {
				continue
			}
			if err := foreignKeyTypesError(child, fk, nfk.name, table); err != nil {
				return err
			}
		}
	}
	return nil
}

// createdTableForeignKeyTypesLocked checks a new table's foreign keys and
// those other tables declared on it before it existed (FOREIGN_KEY_CHECKS=0,
// as dumps create tables in any order): MySQL refuses either (3780).
func (c *Catalog) createdTableForeignKeyTypesLocked(table *TableDef) error {
	for _, fk := range table.ForeignKeys {
		if err := storedGeneratedForeignKeyError(table, fk); err != nil {
			return err
		}
	}
	for i, fk := range table.ForeignKeys {
		if err := foreignKeySetNullError(table, fk, foreignKeyName(table, fk, i)); err != nil {
			return err
		}
		if err := foreignKeyTypesError(table, fk, foreignKeyName(table, fk, i), c.foreignKeyParentLocked(table, fk)); err != nil {
			return err
		}
	}
	names := make([]string, 0, len(c.tables))
	for name := range c.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		child := c.tables[name]
		if strings.EqualFold(child.Name, table.Name) {
			continue
		}
		for i, fk := range child.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, table.Name) {
				if err := foreignKeyTypesError(child, fk, foreignKeyName(child, fk, i), table); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// ForeignKeyTypesAfterModify returns MySQL's 1830 or 3780 for the column
// definitions the MODIFY/CHANGE actions of one ALTER TABLE give table
// (changes[i] replacing the column named oldNames[i]), checked together
// before any action runs: the table's foreign keys and then those the
// statement adds (added; unnamed ones as they will be named), or with
// existing the foreign keys referencing the table. MySQL prepares the
// table's own keys before it refuses a copy renaming a key's column
// (1846), and the referencing ones after it, both before it checks
// defaults or copies a row. Keys are met in MySQL's order; nil when nothing applies.
func (c *Catalog) ForeignKeyTypesAfterModify(table string, changes []query.ColumnDef, oldNames []string, added []query.ForeignKeyDef, existing bool) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok || len(changes)+len(added) == 0 {
		return nil
	}
	cols := append([]ColumnDef(nil), t.Columns...)
	changed := map[string]bool{}
	for i := range changes {
		ch := &changes[i]
		if ch.SQLType == "" {
			continue
		}
		for j := range cols {
			if !strings.EqualFold(cols[j].Name, oldNames[i]) {
				continue
			}
			col := cols[j]
			col.Type = tokenTypeToColumnType(ch.Type)
			col.SQLType = ch.SQLType
			col.NotNull = ch.NotNull || col.PrimaryKey || containsFold(t.PrimaryKey, col.Name)
			col.Collation = normalizeCollation(ch.Collation)
			if col.Collation == "" && t.Collation != "" && columnTakesCollation(&col) {
				col.Collation = t.Collation
			}
			cols[j] = col // the name is kept: keys still name the old one
			changed[strings.ToLower(col.Name)] = true
		}
	}
	anyChanged := func(names []string) bool {
		for _, n := range names {
			if changed[strings.ToLower(n)] {
				return true
			}
		}
		return false
	}
	newTable := *t
	newTable.Columns = cols
	newTable.columnIndices = nil
	for _, nfk := range foreignKeysByName(&newTable) {
		if existing {
			break
		}
		fk := nfk.fk
		own := anyChanged(fk.Columns)
		if !own && !(strings.EqualFold(fk.ReferencedTable, t.Name) && anyChanged(fk.ReferencedColumns)) {
			continue
		}
		if own {
			if err := foreignKeySetNullError(&newTable, fk, nfk.name); err != nil {
				return err
			}
		}
		parent := c.foreignKeyParentLocked(&newTable, fk)
		if strings.EqualFold(fk.ReferencedTable, t.Name) {
			parent = &newTable
		}
		if err := foreignKeyTypesError(&newTable, fk, nfk.name, parent); err != nil {
			return err
		}
	}
	if !existing {
		generated := largestForeignKeyNumber(t) // unnamed keys are numbered past it
		for _, a := range added {
			if a.Name == "" {
				generated++
				a.Name = fmt.Sprintf("%s_ibfk_%d", t.Name, generated)
			}
			fk := ForeignKeyDef{Name: a.Name, Columns: a.Columns, ReferencedTable: a.ReferencedTable, ReferencedColumns: a.ReferencedColumns}
			parent := c.tables[a.ReferencedTable]
			if strings.EqualFold(a.ReferencedTable, t.Name) {
				parent = &newTable
			}
			if parent == nil {
				continue
			}
			if err := foreignKeyTypesError(&newTable, fk, a.Name, parent); err != nil {
				return err
			}
		}
		return nil
	}
	for _, name := range c.tableNamesInKeyOrderLocked() {
		child := c.tables[name]
		if strings.EqualFold(child.Name, t.Name) {
			continue
		}
		for _, nfk := range foreignKeysByName(child) {
			if !strings.EqualFold(nfk.fk.ReferencedTable, t.Name) || !anyChanged(nfk.fk.ReferencedColumns) {
				continue
			}
			if err := foreignKeyTypesError(child, nfk.fk, nfk.name, &newTable); err != nil {
				return err
			}
		}
	}
	return nil
}
