package catalog

import "strings"

// ConvertTableCharset runs ALTER TABLE ... CONVERT TO CHARACTER SET:
// the table default and every text column take collation (MySQL resets
// columns with their own collation too, which stay declared). Text is stored as UTF-8 whatever
// the character set, so rows are not rewritten; a TEXT type grows to the
// next size when the new character set needs more bytes per character
// (utf8mb3 TEXT becomes MEDIUMTEXT in utf8mb4, as MySQL does so the column
// still holds as many characters), and indexes are rebuilt for the new
// comparison rules.
func (c *Catalog) ConvertTableCharset(tableName, collation string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	table, ok := c.tables[tableName]
	if !ok {
		return ErrTableNotFound
	}
	norm := normalizeCollation(collation)
	if norm == "" {
		return nil
	}
	newWidth := charsetMaxBytes(collationCharset(norm))
	oldCols := make([]ColumnDef, len(table.Columns))
	copy(oldCols, table.Columns)
	oldCollation := table.Collation
	cols := make([]ColumnDef, len(table.Columns))
	copy(cols, table.Columns)
	for i := range cols {
		col := &cols[i]
		if !columnTakesCollation(col) {
			continue
		}
		old := col.Collation
		if old == "" {
			old = tableCollation(table)
		}
		if charsetMaxBytes(collationCharset(old)) < newWidth {
			col.SQLType = widerTextType(col.SQLType)
		}
		// A column with its own collation keeps it declared (MySQL's SHOW
		// CREATE then writes CHARACTER SET and COLLATE for it).
		col.Collation = norm
		col.ForeignCharset = foreignCollation(collation)
	}
	table.Columns = cols
	oldForeign := table.ForeignCharset
	table.Collation = norm
	table.ForeignCharset = foreignCollation(collation)
	table.buildColumnIndexCache()
	if err := c.rebuildTableIndexesLocked(tableName); err != nil {
		table.Columns, table.Collation, table.ForeignCharset = oldCols, oldCollation, oldForeign
		table.buildColumnIndexCache()
		return err
	}
	if err := c.storeTableDef(table); err != nil {
		return err
	}
	if c.isCurrentTxnActive() {
		// Undone in reverse: the table collation first, so the indexes are
		// rebuilt under the old one.
		c.appendUndoEntry(undoEntry{action: undoAlterModifyColumn, tableName: tableName, oldColumns: oldCols, rebuildIndexes: true})
		c.appendUndoEntry(undoEntry{action: undoAlterTableOptions, tableName: tableName, oldCollation: oldCollation, oldComment: table.Comment})
	}
	return nil
}

// charsetMaxBytes is the most bytes a character takes in charset.
func charsetMaxBytes(charset string) int {
	if charset == "utf8mb3" {
		return 3
	}
	return 4
}

// widerTextType is the next larger TEXT type of a TINYTEXT, TEXT or
// MEDIUMTEXT declaration (others are returned as they are).
func widerTextType(sqlType string) string {
	base := strings.ToUpper(strings.TrimSpace(sqlType))
	rest := ""
	if i := strings.IndexAny(base, " ("); i >= 0 {
		base, rest = base[:i], strings.TrimSpace(sqlType)[i:]
	}
	switch base {
	case "TINYTEXT":
		return "TEXT" + rest
	case "TEXT":
		if strings.HasPrefix(strings.TrimSpace(rest), "(") {
			return sqlType // TEXT(n) is sized by its length
		}
		return "MEDIUMTEXT" + rest
	case "MEDIUMTEXT":
		return "LONGTEXT" + rest
	}
	return sqlType
}
