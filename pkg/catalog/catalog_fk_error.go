package catalog

import (
	"strings"
)

// ForeignKeyError is a violated foreign key. Its Error text is the
// engine's; MySQLMessage words it as MySQL does (errors 1451 and 1452),
// naming the constraint, its columns and the referenced table, which ORMs
// read (Prisma's P2003 field).
type ForeignKeyError struct {
	// Parent: deleting or updating a referenced row was refused (1451);
	// otherwise a child row references a missing row (1452).
	Parent     bool
	Table      string // the child table
	Constraint string
	FK         ForeignKeyDef
	msg        string
}

func (e *ForeignKeyError) Error() string { return e.msg }

// Unwrap lets errors.Is match ErrReferencedRowExists or
// ErrForeignKeyViolation.
func (e *ForeignKeyError) Unwrap() error {
	if e.Parent {
		return ErrReferencedRowExists
	}
	return ErrForeignKeyViolation
}

// MySQLMessage is the error as MySQL words it, with db the schema name.
func (e *ForeignKeyError) MySQLMessage(db string) string {
	q := func(names []string) string {
		quoted := make([]string, len(names))
		for i, n := range names {
			quoted[i] = "`" + n + "`"
		}
		return strings.Join(quoted, ", ")
	}
	var b strings.Builder
	if e.Parent {
		b.WriteString("Cannot delete or update a parent row: a foreign key constraint fails (")
	} else {
		b.WriteString("Cannot add or update a child row: a foreign key constraint fails (")
	}
	b.WriteString("`" + db + "`.`" + e.Table + "`, CONSTRAINT `" + e.Constraint + "` FOREIGN KEY (" + q(e.FK.Columns) +
		") REFERENCES `" + e.FK.ReferencedTable + "` (" + q(e.FK.ReferencedColumns) + ")")
	// The referential actions as SHOW CREATE TABLE writes them: a
	// declared RESTRICT is named (it was left out).
	for _, a := range [][2]string{{"DELETE", e.FK.OnDelete}, {"UPDATE", e.FK.OnUpdate}} {
		if rule := referentialRule(a[1]); rule != "NO ACTION" {
			b.WriteString(" ON " + a[0] + " " + rule)
		}
	}
	b.WriteString(")")
	return b.String()
}

// foreignKeyConstraintName is fk's name in t (MySQL's generated t_ibfk_N
// for an unnamed one).
func foreignKeyConstraintName(t *TableDef, fk ForeignKeyDef) string {
	if fk.Name != "" || t == nil {
		return fk.Name
	}
	for i, f := range t.ForeignKeys {
		if strings.EqualFold(f.ReferencedTable, fk.ReferencedTable) && strings.EqualFold(strings.Join(f.Columns, ","), strings.Join(fk.Columns, ",")) {
			return foreignKeyName(t, f, i)
		}
	}
	return ""
}

// childForeignKeyError: a row of t references a missing row through fk.
func childForeignKeyError(t *TableDef, fk ForeignKeyDef, msg string) error {
	return &ForeignKeyError{Table: t.Name, Constraint: foreignKeyConstraintName(t, fk), FK: fk, msg: msg}
}

// parentForeignKeyError: rows of the child table reference the row being
// deleted or updated through fk.
func (c *Catalog) parentForeignKeyError(childTable string, fk ForeignKeyDef) error {
	t, _ := c.getTableLocked(childTable)
	return &ForeignKeyError{Parent: true, Table: childTable, Constraint: foreignKeyConstraintName(t, fk), FK: fk, msg: ErrReferencedRowExists.Error()}
}
