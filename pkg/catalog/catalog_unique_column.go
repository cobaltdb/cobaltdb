package catalog

import (
	"fmt"
	"strings"
)

// UniqueColumnsWithoutIndex lists the columns of table declared UNIQUE at
// column level (ColumnDef.Unique) that no single-column unique index
// enforces. Such a column was checked by reading the whole table on every
// INSERT, UPDATE and COMMIT; the engine gives each an index
// (DB.indexUniqueColumns).
func (c *Catalog) UniqueColumnsWithoutIndex(table string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok || t.Partition != nil || t.Type == "foreign" {
		return nil
	}
	covered := map[string]bool{}
	for _, idx := range c.indexes {
		if idx.Unique && !idx.prefixKeyed() && len(idx.Columns) == 1 && strings.EqualFold(idx.TableName, t.Name) {
			covered[strings.ToLower(idx.Columns[0])] = true
		}
	}
	var out []string
	for _, col := range t.Columns {
		if col.Unique && !covered[strings.ToLower(col.Name)] {
			out = append(out, col.Name)
		}
	}
	return out
}

// ClearColumnUnique drops a column's column-level UNIQUE flag once a
// unique index enforces it, so the index is the constraint (as in MySQL,
// where a UNIQUE column is a unique key named after it): DROP INDEX then
// removes uniqueness, and checks go through the index.
func (c *Catalog) ClearColumnUnique(table, column string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.tables[table]
	if !ok {
		return ErrTableNotFound
	}
	for i := range t.Columns {
		if strings.EqualFold(t.Columns[i].Name, column) {
			t.Columns[i].Unique = false
			c.invalidateSchemaCache()
			return nil
		}
	}
	return fmt.Errorf("column %s not found in table %s", column, table)
}
