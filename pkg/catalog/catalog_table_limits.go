package catalog

import (
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"
)

// InnoDB's and MySQL's limits on a table's definition.
const (
	maxTableColumns  = 1017 // InnoDB's columns per table, hidden ones included
	maxTableKeys     = 64   // MAX_KEY: keys per table, PRIMARY and FULLTEXT ones included
	maxKeyParts      = 16   // MAX_REF_PARTS
	maxTableComment  = 2048 // TABLE_COMMENT_MAXLEN, in characters
	maxColumnComment = 1024 // COLUMN_COMMENT_MAXLEN
	maxIndexComment  = 1024 // INDEX_COMMENT_MAXLEN
)

var (
	errTooManyColumns  = errors.New("Too many columns")                                   //nolint:staticcheck // MySQL's message (1117)
	errTooManyKeys     = errors.New("Too many keys specified; max 64 keys allowed")       //nolint:staticcheck // MySQL's message (1069)
	errTooManyKeyParts = errors.New("Too many key parts specified; max 16 parts allowed") //nolint:staticcheck // MySQL's message (1070)
)

// commentTooLong is MySQL's 1628 (table), 1629 (field) or 1688 (index).
func commentTooLong(kind, name string, max int) error {
	return fmt.Errorf("Comment for %s '%s' is too long (max = %d)", kind, name, max) //nolint:staticcheck // MySQL's message
}

// fitComment checks comment against max characters: the error when
// writes are strict, else the comment cut to max with the error as a
// warning, as MySQL does without strict mode.
func fitComment(comment *string, kind, name string, max int) error {
	if utf8.RuneCountInString(*comment) <= max {
		return nil
	}
	err := commentTooLong(kind, name, max)
	if lenient, _ := lenientWrite(); !lenient {
		return err
	}
	noteWarning(err)
	runes := []rune(*comment)
	*comment = string(runes[:max])
	return nil
}

// tableKeyCountLocked is the keys MySQL counts for table: its primary key,
// indexes (generated ones for foreign keys included, the hidden index of
// a case-insensitive primary key not) and full-text indexes.
func (c *Catalog) tableKeyCountLocked(t *TableDef) int {
	n := 0
	if len(t.PrimaryKey) > 0 {
		n++
	}
	for _, idx := range c.indexes {
		if idx != nil && !idx.Hidden && strings.EqualFold(idx.TableName, t.Name) {
			n++
		}
	}
	for _, f := range c.ftsIndexes {
		if f != nil && strings.EqualFold(f.TableName, t.Name) {
			n++
		}
	}
	return n
}

// TableDefinitionLimitError checks table's definition against MySQL's
// limits after a CREATE or ALTER TABLE: 1117 past 1017 columns (generated
// and the hidden columns of functional key parts included), 1069 past 64
// keys, 1070 for a key of more than 16 parts, and comments past their
// lengths (1628, 1629, 1688; cut with a warning without strict mode). The
// caller undoes the statement on an error.
func (c *Catalog) TableDefinitionLimitError(table string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.tables[table]
	if t == nil {
		return nil
	}
	if len(t.Columns) > maxTableColumns {
		return errTooManyColumns
	}
	if c.tableKeyCountLocked(t) > maxTableKeys {
		return errTooManyKeys
	}
	if len(t.PrimaryKey) > maxKeyParts {
		return errTooManyKeyParts
	}
	for _, idx := range c.indexes {
		if idx != nil && strings.EqualFold(idx.TableName, t.Name) && len(idx.Columns) > maxKeyParts {
			return errTooManyKeyParts
		}
	}
	for _, f := range c.ftsIndexes {
		if f != nil && strings.EqualFold(f.TableName, t.Name) && len(f.Columns) > maxKeyParts {
			return errTooManyKeyParts
		}
	}
	if err := fitComment(&t.Comment, "table", GivenTableName(t.Name), maxTableComment); err != nil {
		return err
	}
	for i := range t.Columns {
		if err := fitComment(&t.Columns[i].Comment, "field", t.Columns[i].Name, maxColumnComment); err != nil {
			return err
		}
	}
	for _, idx := range c.indexes {
		if idx != nil && strings.EqualFold(idx.TableName, t.Name) {
			if err := fitComment(&idx.Comment, "index", idx.DisplayName(), maxIndexComment); err != nil {
				return err
			}
		}
	}
	for _, f := range c.ftsIndexes {
		if f != nil && strings.EqualFold(f.TableName, t.Name) {
			if err := fitComment(&f.Comment, "index", f.DisplayName(), maxIndexComment); err != nil {
				return err
			}
		}
	}
	return nil
}

// NewIndexLimitError checks a CREATE INDEX on table of parts key parts,
// functional of them expressions (each a hidden column), against the same
// limits before it runs; comment is cut without strict mode.
func (c *Catalog) NewIndexLimitError(table, name string, parts, functional int, comment *string) error {
	c.mu.RLock()
	t := c.tables[table]
	var columns, keys int
	if t != nil {
		columns, keys = len(t.Columns), c.tableKeyCountLocked(t)
	}
	c.mu.RUnlock()
	if t == nil {
		return nil
	}
	if keys+1 > maxTableKeys {
		return errTooManyKeys
	}
	if parts > maxKeyParts {
		return errTooManyKeyParts
	}
	if columns+functional > maxTableColumns {
		return errTooManyColumns
	}
	if comment != nil {
		return fitComment(comment, "index", name, maxIndexComment)
	}
	return nil
}
