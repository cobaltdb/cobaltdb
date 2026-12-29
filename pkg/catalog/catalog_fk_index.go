package catalog

import (
	"sort"
	"strings"
)

// ForeignKeyIndexNeed is a foreign key that no index or primary key leads
// with, and the name MySQL would give the index it creates for it.
type ForeignKeyIndexNeed struct {
	Name    string // the constraint's name, or its first column for an unnamed key
	Columns []string
}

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
	var need []*ForeignKeyDef
	for i := range t.ForeignKeys {
		if fk := &t.ForeignKeys[i]; len(fk.Columns) > 0 && !c.keyLeadsWithLocked(t, fk.Columns) {
			need = append(need, fk)
		}
	}
	// As MySQL prepares the generated keys: one that another key's
	// columns start with is dropped, and of keys over the same columns
	// the last one stays, so FOREIGN KEY x2 (a) ..., FOREIGN KEY x1 (a)
	// ... is indexed by x1, and FOREIGN KEY (a) ..., FOREIGN KEY (a, b)
	// ... by (a, b) alone.
	var out []ForeignKeyIndexNeed
	for i, fk := range need {
		covered := false
		for j, other := range need {
			if j != i && columnsLead(other.Columns, fk.Columns) && (len(other.Columns) > len(fk.Columns) || j > i) {
				covered = true
				break
			}
		}
		if !covered {
			out = append(out, ForeignKeyIndexNeed{Name: fk.generatedIndexName(), Columns: append([]string(nil), fk.Columns...)})
		}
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

// ForeignKeysNeedingIndex lists the foreign keys of idxName's table that
// need it (no other key starts with their columns), with their names.
func (c *Catalog) ForeignKeysNeedingIndex(idxName string) (names []string, columns [][]string) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	idx, ok := c.indexes[idxName]
	if !ok {
		return nil, nil
	}
	t, ok := c.tables[idx.TableName]
	if !ok {
		return nil, nil
	}
	for _, nfk := range foreignKeysByName(t) {
		if columnsLead(idx.Columns, nfk.fk.Columns) && !c.keyLeadsWithLocked(t, nfk.fk.Columns, idxName) {
			names = append(names, nfk.name)
			columns = append(columns, nfk.fk.Columns)
		}
	}
	return names, columns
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

// RedundantImplicitIndexes lists table's implicit foreign key indexes
// whose columns the primary key, a UNIQUE column or another index starts
// with, in name order: MySQL drops such a generated index when another key
// covers it, whether or not a foreign key still needs it. keep is never
// listed, and of two implicit indexes on the same columns only the first
// is (dropping it leaves the other needed).
func (c *Catalog) RedundantImplicitIndexes(table, keep string) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok {
		return nil
	}
	var out []string
	for name, idx := range c.indexes {
		if !idx.Implicit || name == keep || !strings.EqualFold(idx.TableName, t.Name) {
			continue
		}
		if c.keyLeadsWithLocked(t, idx.Columns, name) {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	if len(out) > 1 {
		out = out[:1] // the rest are checked again once it is gone
	}
	return out
}

// NewForeignKeyIndexNeed is the index MySQL creates for the foreign key
// ALTER TABLE ... ADD FOREIGN KEY just appended to table when only
// implicit indexes serve its columns: InnoDB does not reuse a generated
// index for a new constraint but generates one named after it, and the
// older generated index, now covered, is dropped.
func (c *Catalog) NewForeignKeyIndexNeed(table string) (ForeignKeyIndexNeed, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t, ok := c.tables[table]
	if !ok || t.Partition != nil || len(t.ForeignKeys) == 0 {
		return ForeignKeyIndexNeed{}, false
	}
	fk := t.ForeignKeys[len(t.ForeignKeys)-1]
	if len(fk.Columns) == 0 {
		return ForeignKeyIndexNeed{}, false
	}
	name := fk.generatedIndexName()
	var implicit []string
	for idxName, idx := range c.indexes {
		if idx.Implicit && strings.EqualFold(idx.TableName, t.Name) {
			if strings.EqualFold(idx.DisplayName(), name) && columnsLead(idx.Columns, fk.Columns) {
				// The index it would generate exists: a second unnamed
				// key on the column (Sequelize's sync alter) keeps it.
				return ForeignKeyIndexNeed{}, false
			}
			implicit = append(implicit, idxName)
		}
	}
	// No key at all serves it either (the statement dropped its index):
	// the index is named after the new key too.
	if c.keyLeadsWithLocked(t, fk.Columns, implicit...) {
		return ForeignKeyIndexNeed{}, false
	}
	return ForeignKeyIndexNeed{Name: name, Columns: append([]string(nil), fk.Columns...)}, true
}

// MoveServingImplicitIndexLast puts the implicit index that alone serves
// table's newest foreign key after the table's other keys. MySQL makes a
// generated foreign key index again when a new constraint needs it, at the
// end of the key list: `ALTER TABLE t ADD FOREIGN KEY (a) ...` over a
// generated index a moves a after the keys added since.
func (c *Catalog) MoveServingImplicitIndexLast(table string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t, ok := c.tables[table]
	if !ok || len(t.ForeignKeys) == 0 {
		return
	}
	fk := t.ForeignKeys[len(t.ForeignKeys)-1]
	var implicit []string
	var serving *IndexDef
	var last int64
	for name, idx := range c.indexes {
		if !strings.EqualFold(idx.TableName, t.Name) {
			continue
		}
		if idx.Seq > last {
			last = idx.Seq
		}
		if idx.Implicit {
			implicit = append(implicit, name)
			if columnsLead(idx.Columns, fk.Columns) && (serving == nil || idx.Seq < serving.Seq) {
				serving = idx
			}
		}
	}
	if serving == nil || serving.Seq == last || c.keyLeadsWithLocked(t, fk.Columns, implicit...) {
		return
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{action: undoIndexOrder, tableName: t.Name, oldIndexSeqs: map[string]int64{serving.Name: serving.Seq}})
	}
	serving.Seq = last + 1
	c.invalidateSchemaCache()
}
