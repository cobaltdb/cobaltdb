package catalog

import (
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// ALTER TABLE statements MySQL runs with ALGORITHM=COPY (named, or forced
// by ADD FOREIGN KEY while foreign key checks are on) may not change the
// data of a column a foreign key uses, on either side: making it NOT NULL,
// narrowing it, or changing its type in a way InnoDB still compares (1832
// for the table's own key, 1833 for another table's key on it), and may
// not rename such a column (1846, ColumnInForeignKey).

// copyAlterForeignKeyLocked returns MySQL's 1833 or 1832 when a MODIFY or
// CHANGE of old into newCol changes the data of a column of table (its
// definition before the statement) that a foreign key uses.
func (c *Catalog) copyAlterForeignKeyLocked(table *TableDef, old, newCol *ColumnDef) error {
	if !foreignKeyColumnDataChanged(table, old, newCol) {
		return nil
	}
	names := make([]string, 0, len(c.tables))
	for name := range c.tables {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		child := c.tables[name]
		for i, fk := range child.ForeignKeys {
			if strings.EqualFold(fk.ReferencedTable, table.Name) && containsFold(fk.ReferencedColumns, old.Name) {
				return fmt.Errorf("Cannot change column '%s': used in a foreign key constraint '%s' of table '%s.%s'", //nolint:staticcheck // MySQL's message (1833)
					old.Name, foreignKeyName(child, fk, i), c.currentSchemaName(), child.Name)
			}
		}
	}
	for i, fk := range table.ForeignKeys {
		if containsFold(fk.Columns, old.Name) {
			return fmt.Errorf("Cannot change column '%s': used in a foreign key constraint '%s'", old.Name, foreignKeyName(table, fk, i)) //nolint:staticcheck // MySQL's message (1832)
		}
	}
	return nil
}

// foreignKeyColumnDataChanged reports a column change InnoDB's copy
// cannot keep a foreign key's values through (Field::is_equal fails, or
// the column becomes NOT NULL): a VARCHAR or VARBINARY may only grow
// within its length prefix's size.
func foreignKeyColumnDataChanged(table *TableDef, old, newCol *ColumnDef) bool {
	if !old.NotNull && !old.PrimaryKey && (newCol.NotNull || newCol.PrimaryKey) {
		return true
	}
	return columnTypeCopied(table, old, newCol)
}

// columnTypeCopied reports a declared type change InnoDB makes by copying
// the table: any change but widening a VARCHAR/VARBINARY within its
// length byte.
func columnTypeCopied(table *TableDef, old, newCol *ColumnDef) bool {
	ot, nt := comparableDeclaredType(old.SQLType), comparableDeclaredType(newCol.SQLType)
	if ot == "" || nt == "" || ot == nt {
		return false
	}
	ob, on, ook := variableLengthType(ot)
	nb, nn, nok := variableLengthType(nt)
	if !ook || !nok || ob != nb || nn < on {
		return true
	}
	width := 1
	if ob == "varchar" {
		width = charsetMaxBytes(collationCharset(fkCollation(table, newCol)))
	}
	return (on*width <= 255) != (nn*width <= 255)
}

var integerDisplayWidth = regexp.MustCompile(`^(tinyint|smallint|mediumint|int|bigint)\(\d+\)`)

// comparableDeclaredType is a declared type in one spelling: lower case,
// INTEGER as int, no integer display width, no zero precision.
func comparableDeclaredType(sqlType string) string {
	t := strings.Join(strings.Fields(strings.ToLower(sqlType)), " ")
	switch {
	case strings.HasPrefix(t, "integer"):
		t = "int" + t[len("integer"):]
	case t == "bool" || t == "boolean":
		t = "tinyint(1)"
	}
	if !strings.HasPrefix(t, "tinyint(1)") {
		t = integerDisplayWidth.ReplaceAllString(t, "$1")
	}
	for _, base := range []string{"datetime", "timestamp", "time"} {
		if strings.HasPrefix(t, base+"(0)") {
			t = base + t[len(base)+3:]
		}
	}
	return t
}

// variableLengthType reads varchar(n) and varbinary(n).
func variableLengthType(t string) (string, int, bool) {
	for _, base := range []string{"varchar", "varbinary"} {
		if strings.HasPrefix(t, base+"(") && strings.HasSuffix(t, ")") {
			n, err := strconv.Atoi(t[len(base)+1 : len(t)-1])
			return base, n, err == nil
		}
	}
	return "", 0, false
}

// ColumnTypeRebuilds reports whether MySQL changes column of table to
// sqlType by copying the table (ALGORITHM=COPY): any type change but a
// VARCHAR or VARBINARY growing within its length prefix's size.
func (c *Catalog) ColumnTypeRebuilds(table, column, sqlType string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return false
	}
	old := columnByName(t, column)
	if old == nil {
		return false
	}
	changed := *old
	changed.SQLType = sqlType
	changed.NotNull, changed.PrimaryKey = old.NotNull, old.PrimaryKey
	return foreignKeyColumnDataChanged(t, old, &changed)
}

// ColumnInForeignKey reports whether a foreign key on table, or one
// referencing it, uses column: MySQL's ALGORITHM=COPY cannot rename it
// (1846). Keys of table named in dropped (lower case), which the
// statement drops, do not count.
func (c *Catalog) ColumnInForeignKey(table, column string, dropped map[string]bool) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return false
	}
	for i, fk := range t.ForeignKeys {
		if containsFold(fk.Columns, column) && !dropped[strings.ToLower(foreignKeyName(t, fk, i))] {
			return true
		}
	}
	for _, child := range c.tables {
		for i, fk := range child.ForeignKeys {
			if strings.EqualFold(child.Name, t.Name) && dropped[strings.ToLower(foreignKeyName(t, fk, i))] {
				continue
			}
			if strings.EqualFold(fk.ReferencedTable, t.Name) && containsFold(fk.ReferencedColumns, column) {
				return true
			}
		}
	}
	return false
}

// ColumnAlterKind is how InnoDB changes column to sqlType (empty: kept)
// and notNull: "copy" when the table is copied (a type change but
// widening a VARCHAR/VARBINARY within its length byte, or adding ENUM/SET
// members at the end within their storage size), "inplace" when it is
// rebuilt in place (that widening, a nullability change), else
// "instant". MySQL's ALGORITHM and LOCK clauses are checked by it.
func (c *Catalog) ColumnAlterKind(table, column, sqlType string, notNull bool) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return "instant"
	}
	old := columnByName(t, column)
	if old == nil {
		return "instant"
	}
	kind := "instant"
	if sqlType != "" {
		changed := *old
		changed.SQLType = sqlType
		ot, nt := comparableDeclaredType(old.SQLType), comparableDeclaredType(sqlType)
		switch {
		case ot == nt:
		case memberListAppended(ot, nt):
		case columnTypeCopied(t, old, &changed):
			return "copy"
		default:
			kind = "inplace"
		}
	}
	if old.NotNull != notNull && !old.PrimaryKey {
		kind = "inplace"
	}
	return kind
}

// memberListAppended reports whether ENUM/SET type nt is ot with members
// added at the end, stored in as many bytes (InnoDB changes it
// instantly).
func memberListAppended(ot, nt string) bool {
	for _, kw := range []string{"enum(", "set("} {
		if !strings.HasPrefix(ot, kw) || !strings.HasPrefix(nt, kw) || !strings.HasSuffix(ot, ")") || !strings.HasSuffix(nt, ")") {
			continue
		}
		oldMembers, newMembers := ot[len(kw):len(ot)-1], nt[len(kw):len(nt)-1]
		if !strings.HasPrefix(newMembers, oldMembers+",") {
			return false
		}
		on, nn := len(listTypeValues(ot)), len(listTypeValues(nt))
		if kw == "enum(" {
			return (on <= 255) == (nn <= 255)
		}
		size := func(n int) int {
			if b := (n + 7) / 8; b > 4 {
				return 8
			} else {
				return b
			}
		}
		return size(on) == size(nn)
	}
	return false
}
