package catalog

import (
	"fmt"
	"strings"
)

// NoteDuplicateIndex records MySQL's warning 1831 when the index just
// created as name on table repeats an earlier explicit key of the table:
// the same kind (UNIQUE, SPATIAL or plain) over the same key parts, as
// sql_table.cc's check_duplicate_key compares them. Keys the engine adds
// itself (foreign key indexes, hidden ones) are never compared.
func (c *Catalog) NoteDuplicateIndex(table, name string) {
	c.mu.RLock()
	t := c.tables[table]
	idx := c.indexes[name]
	if t == nil || idx == nil || t.Temporary || idx.Hidden || idx.Implicit {
		c.mu.RUnlock()
		return
	}
	dup := false
	for _, other := range c.indexes {
		if other == nil || other == idx || other.Hidden || other.Implicit || !strings.EqualFold(other.TableName, idx.TableName) ||
			other.Unique != idx.Unique || other.Spatial != idx.Spatial || other.Seq > idx.Seq || !sameKeyParts(other, idx) {
			continue
		}
		dup = true
		break
	}
	display := idx.DisplayName()
	c.mu.RUnlock()
	if dup {
		noteWarning(duplicateIndexWarning{index: display, table: c.currentSchemaName() + "." + table})
	}
}

// NoteDuplicateFullTextIndex is NoteDuplicateIndex for a FULLTEXT key.
func (c *Catalog) NoteDuplicateFullTextIndex(table, name string) {
	c.mu.RLock()
	t := c.tables[table]
	if t == nil || t.Temporary {
		c.mu.RUnlock()
		return
	}
	var idx *FTSIndexDef
	for _, f := range c.ftsIndexes {
		if f != nil && strings.EqualFold(f.TableName, table) && strings.EqualFold(f.DisplayName(), name) {
			idx = f
		}
	}
	dup := false
	if idx != nil {
		for _, f := range c.ftsIndexes {
			if f != nil && f != idx && strings.EqualFold(f.TableName, table) && equalFoldList(f.Columns, idx.Columns) {
				dup = true
			}
		}
	}
	c.mu.RUnlock()
	if dup {
		noteWarning(duplicateIndexWarning{index: name, table: c.currentSchemaName() + "." + table})
	}
}

// HasFullTextIndex reports whether table has a FULLTEXT key.
func (c *Catalog) HasFullTextIndex(table string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	for _, f := range c.ftsIndexes {
		if f != nil && strings.EqualFold(f.TableName, table) {
			return true
		}
	}
	return false
}

// ErrFTSDocIDRebuild is InnoDB's warning 124 when a table's first FULLTEXT
// key is added by ALTER TABLE or CREATE INDEX.
var ErrFTSDocIDRebuild = fmt.Errorf("InnoDB rebuilding table to add column FTS_DOC_ID")

func sameKeyParts(a, b *IndexDef) bool {
	if !equalFoldList(a.Columns, b.Columns) {
		return false
	}
	for i := range a.Columns {
		if keyPartLength(a.ColumnOptions, i) != keyPartLength(b.ColumnOptions, i) {
			return false
		}
	}
	return true
}

// keyPartLength is a key part's prefix option ("(10)") and direction
// (" DESC"; ASC is the default), as MySQL compares key parts.
func keyPartLength(options []string, i int) string {
	if i >= len(options) {
		return ""
	}
	o := strings.ToUpper(strings.TrimSpace(options[i]))
	prefix := ""
	if j := strings.IndexByte(o, ')'); strings.HasPrefix(o, "(") && j > 0 {
		prefix, o = o[:j+1], strings.TrimSpace(o[j+1:])
	}
	if o == "DESC" {
		return prefix + " DESC"
	}
	return prefix
}

func equalFoldList(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !strings.EqualFold(a[i], b[i]) {
			return false
		}
	}
	return true
}

// duplicateIndexWarning is MySQL's ER_DUPLICATED_INDEX (1831), a warning.
type duplicateIndexWarning struct{ index, table string }

func (w duplicateIndexWarning) Error() string {
	return fmt.Sprintf("Duplicate index '%s' defined on the table '%s'. This is deprecated and will be disallowed in a future release.", w.index, w.table)
}
