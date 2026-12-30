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
// leave a child without an index or a parent without a unique key
// (MySQL refuses that DROP INDEX with error 1553).
func (c *Catalog) IndexNeededByForeignKey(idxName string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.indexNeededByForeignKeyLocked(idxName)
}

func (c *Catalog) indexNeededByForeignKeyLocked(idxName string) bool {
	idx, ok := c.indexes[idxName]
	if !ok {
		return false
	}
	return c.foreignKeyRequiresIndexLocked(idx, idxName)
}

// Before a DROP, exclude the index itself. At commit the index has gone
// and a replacement under the same name must be considered.
func (c *Catalog) foreignKeyRequiresIndexLocked(idx *IndexDef, exclude ...string) bool {
	t, ok := c.tables[idx.TableName]
	if !ok {
		return false
	}
	if idx.Unique && !idx.Hidden && !idx.prefixKeyed() && c.referencedKeyNeededLocked(t, idx.Columns, idx) {
		return true
	}
	for _, fk := range t.ForeignKeys {
		if !indexCoversForeignKey(idx, fk.Columns) {
			continue
		}
		if !c.keyLeadsWithLocked(t, fk.Columns, exclude...) {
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
		if indexCoversForeignKey(idx, nfk.fk.Columns) && !c.keyLeadsWithLocked(t, nfk.fk.Columns, idxName) {
			names = append(names, nfk.name)
			columns = append(columns, nfk.fk.Columns)
		}
	}
	return names, columns
}

// keyLeadsWithLocked reports whether the primary key, a UNIQUE column or
// an index of t other than the excluded ones starts with cols.
func (c *Catalog) keyLeadsWithLocked(t *TableDef, cols []string, exclude ...string) bool {
	if primaryKeyCovers(t, cols) {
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
		if idx.Hidden || !strings.EqualFold(idx.TableName, t.Name) || !indexCoversForeignKey(idx, cols) {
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

// A child key can have additional parts, including truncated ones, after
// the foreign key. Its leading parts must contain the complete values.
func indexCoversForeignKey(idx *IndexDef, cols []string) bool {
	if !columnsLead(idx.Columns, cols) {
		return false
	}
	for i, length := range idx.PrefixLengths {
		if i < len(cols) && length > 0 {
			return false
		}
	}
	return true
}

func primaryKeyCovers(t *TableDef, cols []string) bool {
	if !columnsLead(t.PrimaryKey, cols) {
		return false
	}
	options, err := keyPartOptions(t, t.PrimaryKey, t.PrimaryKeyOptions)
	if err != nil {
		return false
	}
	for i, opt := range options {
		if i < len(cols) && keyPartPrefixLength(opt) > 0 {
			return false
		}
	}
	return true
}

// referencedKeyNeededLocked checks incoming references before dropping
// the primary key (dropping == nil) or a secondary unique index.
func (c *Catalog) referencedKeyNeededLocked(t *TableDef, cols []string, dropping *IndexDef) bool {
	if dropping != nil && sameColumnList(t.PrimaryKey, cols) && primaryKeyCovers(t, cols) {
		return false
	}
	return c.anyReferenceLocked(t, func(ref []string) bool {
		return sameColumnList(cols, ref) && !c.hasSecondaryUniqueKeyLocked(t, ref, dropping)
	})
}

// MissingReferencedKey checks incoming references after all key changes
// in a multi-action ALTER have run, allowing a replacement unique key.
func (c *Catalog) MissingReferencedKey(table string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	t := c.tables[table]
	if t == nil {
		return false
	}
	return c.anyReferenceLocked(t, func(ref []string) bool {
		return !c.hasUniqueKeyForColumnsLocked(t, ref)
	})
}

func (c *Catalog) anyReferenceLocked(t *TableDef, match func([]string) bool) bool {
	for _, child := range c.tables {
		for _, fk := range child.ForeignKeys {
			if !strings.EqualFold(fk.ReferencedTable, t.Name) {
				continue
			}
			ref := fk.ReferencedColumns
			if len(ref) == 0 {
				ref = t.PrimaryKey
			}
			if match(ref) {
				return true
			}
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

// ImplicitIndexCoveredBy checks whether a proposed key can take over
// the generated index's name without truncating any required part.
func (c *Catalog) ImplicitIndexCoveredBy(name string, cols, options []string) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.implicitIndexCoveredByLocked(name, cols, options)
}

func (c *Catalog) implicitIndexCoveredByLocked(name string, cols, options []string) bool {
	idx := c.indexes[name]
	if idx == nil || !idx.Implicit || !columnsLead(cols, idx.Columns) {
		return false
	}
	t := c.tables[idx.TableName]
	if t == nil {
		return false
	}
	normalized, err := keyPartOptions(t, cols, options)
	if err != nil {
		return false
	}
	proposed := IndexDef{Columns: cols, PrefixLengths: uniquePrefixLengths(t, cols, normalized)}
	return indexCoversForeignKey(&proposed, idx.Columns)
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
			if strings.EqualFold(idx.DisplayName(), name) && indexCoversForeignKey(idx, fk.Columns) {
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
			if indexCoversForeignKey(idx, fk.Columns) && (serving == nil || idx.Seq < serving.Seq) {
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
