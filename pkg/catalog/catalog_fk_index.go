package catalog

import (
	"regexp"
	"strings"
)

// ForeignKeyIndexNeed is a foreign key that no index or primary key leads
// with, and the name MySQL would give the index it creates for it.
type ForeignKeyIndexNeed struct {
	Name    string // the constraint's name, or its first column for an unnamed key
	Columns []string
}

var generatedFKName = regexp.MustCompile(`(?i)_ibfk_[0-9]+$`)

// ForeignKeysWithoutIndex lists table's foreign keys whose columns no
// index, primary key or UNIQUE column starts with. InnoDB creates an
// index for each (named after the constraint, or after the first column
// of an unnamed key); without one, every parent DELETE/UPDATE read the
// whole child table and `WHERE parent_id = ?` scanned it. ORMs that target
// MySQL (Prisma, Laravel's foreignId()->constrained(), TypeORM,
// Sequelize) rely on that index and do not declare it.
func (c *Catalog) ForeignKeysWithoutIndex(table string) []ForeignKeyIndexNeed {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok || t.Partition != nil || t.Type == "foreign" {
		return nil
	}
	var out []ForeignKeyIndexNeed
	for _, fk := range t.ForeignKeys {
		if len(fk.Columns) == 0 || c.keyLeadsWithLocked(t, fk.Columns) {
			continue
		}
		dup := false
		for _, n := range out {
			dup = dup || columnsLead(n.Columns, fk.Columns)
		}
		if dup {
			continue
		}
		name := fk.Name
		if name == "" || generatedFKName.MatchString(name) {
			name = fk.Columns[0]
		}
		out = append(out, ForeignKeyIndexNeed{Name: name, Columns: append([]string(nil), fk.Columns...)})
	}
	return out
}

// IndexNeededByForeignKey reports whether dropping index idxName would
// leave a foreign key of its table without an index leading with its
// columns (MySQL refuses that DROP INDEX with error 1553).
func (c *Catalog) IndexNeededByForeignKey(idxName string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	idx, ok := c.indexes[idxName]
	if !ok {
		return false
	}
	t, ok := c.tables[idx.TableName]
	if !ok {
		return false
	}
	for _, fk := range t.ForeignKeys {
		if !columnsLead(idx.Columns, fk.Columns) {
			continue
		}
		if !c.keyLeadsWithLocked(t, fk.Columns, idxName) {
			return true
		}
	}
	return false
}

// keyLeadsWithLocked reports whether the primary key, a UNIQUE column or
// an index of t other than the excluded ones starts with cols.
func (c *Catalog) keyLeadsWithLocked(t *TableDef, cols []string, exclude ...string) bool {
	if columnsLead(t.PrimaryKey, cols) {
		return true
	}
	if len(cols) == 1 {
		for _, col := range t.Columns {
			if col.Unique && strings.EqualFold(col.Name, cols[0]) {
				return true
			}
		}
	}
	for name, idx := range c.indexes {
		if !strings.EqualFold(idx.TableName, t.Name) || !columnsLead(idx.Columns, cols) {
			continue
		}
		excluded := false
		for _, e := range exclude {
			excluded = excluded || name == e
		}
		if !excluded {
			return true
		}
	}
	return false
}

// columnsLead reports whether key starts with cols (case-insensitively).
func columnsLead(key, cols []string) bool {
	if len(cols) == 0 || len(cols) > len(key) {
		return false
	}
	for i, col := range cols {
		if !strings.EqualFold(key[i], col) {
			return false
		}
	}
	return true
}

// IsImplicitIndexOf reports whether idxName is an index the engine created
// for a foreign key of table (IndexDef.Implicit).
func (c *Catalog) IsImplicitIndexOf(idxName, table string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	idx, ok := c.indexes[idxName]
	return ok && idx.Implicit && strings.EqualFold(idx.TableName, table)
}

// RedundantImplicitIndexes lists table's implicit foreign key indexes that
// another index or the primary key now serves: MySQL drops such an index
// when the user creates one that takes its place.
func (c *Catalog) RedundantImplicitIndexes(table string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return nil
	}
	var out []string
	for name, idx := range c.indexes {
		if !idx.Implicit || !strings.EqualFold(idx.TableName, t.Name) {
			continue
		}
		for _, fk := range t.ForeignKeys {
			if columnsLead(idx.Columns, fk.Columns) && c.keyLeadsWithLocked(t, fk.Columns, name) {
				out = append(out, name)
				break
			}
		}
	}
	return out
}
