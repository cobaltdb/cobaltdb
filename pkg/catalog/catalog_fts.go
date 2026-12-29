package catalog

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ErrFullTextPartitioned is MySQL's 1214: InnoDB has no FULLTEXT index on a
// partitioned table, so a schema with one could not be loaded into MySQL
// from a dump.
var ErrFullTextPartitioned = errors.New("The used table type doesn't support FULLTEXT indexes") //nolint:staticcheck // MySQL's message (1214)

func (c *Catalog) CreateFTSIndex(name, tableName string, columns []string) error {
	return c.CreateFTSIndexAs(name, "", tableName, columns)
}

// CreateFTSIndexAs is CreateFTSIndex with the index's name within its
// table (FTSIndexDef.KeyName) when it differs from the catalog name.
func (c *Catalog) CreateFTSIndexAs(name, keyName, tableName string, columns []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	if _, exists := c.ftsIndexes[name]; exists {
		return fmt.Errorf("FTS index %s already exists", name)
	}

	// Verify table exists
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return err
	}
	if table.Partition != nil {
		return ErrFullTextPartitioned
	}

	// Verify columns exist
	for _, col := range columns {
		if table.GetColumnIndex(col) == -1 {
			return fmt.Errorf("Key column '%s' doesn't exist in table", col) //nolint:staticcheck // MySQL's message (1072)
		}
	}
	if err := duplicateKeyPart(columns); err != nil {
		return err
	}
	if err := fullTextColumnTypeError(table, columns); err != nil {
		return err
	}

	ftsIndex := &FTSIndexDef{
		Name:      name,
		TableName: tableName,
		Columns:   cloneStringSlice(columns),
		Index:     make(map[string][]int64),
	}
	if keyName != name {
		ftsIndex.KeyName = keyName
	}

	// Build the index from existing data
	tree, exists := c.tableTrees[tableName]
	if exists {
		pendingWrites := c.pendingWritesForTable(tableName)
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("failed to scan table %s for FTS index %s: %w", tableName, name, err)
		}
		defer iter.Close()
		for iter.HasNext() {
			key, value, iterErr := iter.Next()
			if iterErr != nil {
				return fmt.Errorf("failed to read row for FTS index %s: %w", name, iterErr)
			}
			if key == nil || len(value) == 0 {
				break
			}
			if shadowed := pendingWrites.has(string(key)); shadowed {
				continue
			}
			if err := c.addRowToFTSIndexLocked(ftsIndex, table, key, value); err != nil {
				return fmt.Errorf("failed to decode row for FTS index %s: %w", name, err)
			}
		}
		for key, pw := range pendingWrites.all() {
			if pw.Value == nil {
				continue
			}
			if err := c.addRowToFTSIndexLocked(ftsIndex, table, []byte(key), pw.Value); err != nil {
				return fmt.Errorf("failed to decode pending row for FTS index %s: %w", name, err)
			}
		}
	}

	c.ftsIndexes[name] = ftsIndex
	c.dropFTSPostings(name)
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:    undoCreateFTSIndex,
			indexName: name,
		})
	}
	return nil
}

func (c *Catalog) addRowToFTSIndexLocked(ftsIndex *FTSIndexDef, table *TableDef, key, value []byte) error {
	rowData, ok, err := decodeLiveRow(value, len(table.Columns))
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	row := make(map[string]interface{}, len(table.Columns))
	for i, col := range table.Columns {
		if i < len(rowData) {
			row[col.Name] = rowData[i]
		}
	}
	c.indexRowForFTS(ftsIndex, row, key)
	return nil
}

func (c *Catalog) indexRowForFTS(ftsIndex *FTSIndexDef, row map[string]interface{}, key []byte) {
	// Extract row ID from key - use a simple hash of the key
	rowID := int64(0)
	for _, b := range key {
		rowID = rowID*31 + int64(b)
	}
	if rowID < 0 {
		rowID = -rowID
	}

	// Index each column
	for _, col := range ftsIndex.Columns {
		if val, exists := row[col]; exists && val != nil {
			text := ValueToStringKey(val)
			words := tokenize(text)
			for _, word := range words {
				word = toLowerFast(word)
				ftsIndex.Index[word] = append(ftsIndex.Index[word], rowID)
			}
		}
	}
}

func (c *Catalog) DropFTSIndex(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	defer c.invalidateSchemaCache()
	ftsIndex, exists := c.ftsIndexes[name]
	if !exists {
		return fmt.Errorf("FTS index %s not found", name)
	}

	return c.dropFTSIndexLocked(name, ftsIndex)
}

// dropFTSIndexLocked removes a full-text index and its persisted
// definition (Save only writes the indexes that exist, so a definition left
// in the catalog tree came back on the next open).
func (c *Catalog) dropFTSIndexLocked(name string, ftsIndex *FTSIndexDef) error {
	if err := c.deleteCatalogDef("fts:" + name); err != nil {
		return fmt.Errorf("failed to delete full-text index %s metadata: %w", name, err)
	}
	if c.isCurrentTxnActive() {
		c.appendUndoEntry(undoEntry{
			action:      undoDropFTSIndex,
			indexName:   name,
			ftsIndexDef: cloneFTSIndexDef(ftsIndex),
		})
	}
	delete(c.ftsIndexes, name)
	c.dropFTSPostings(name)
	return nil
}

// renameFTSTableLocked points a renamed table's full-text indexes at its
// new name (also run, reversed, by the rename's undo).
func (c *Catalog) renameFTSTableLocked(oldName, newName string) error {
	for _, idx := range c.ftsIndexes {
		if idx != nil && idx.TableName == oldName {
			idx.TableName = newName
			if err := c.storeFTSIndexDef(idx); err != nil {
				return fmt.Errorf("failed to store full-text index %s: %w", idx.Name, err)
			}
		}
	}
	return nil
}

// renameFTSColumnLocked renames a column in table's full-text indexes.
func (c *Catalog) renameFTSColumnLocked(table, oldName, newName string) error {
	for _, idx := range c.ftsIndexes {
		if idx == nil || idx.TableName != table {
			continue
		}
		changed := false
		for i, col := range idx.Columns {
			if strings.EqualFold(col, oldName) {
				idx.Columns[i] = newName
				changed = true
			}
		}
		if changed {
			if err := c.storeFTSIndexDef(idx); err != nil {
				return fmt.Errorf("failed to store full-text index %s: %w", idx.Name, err)
			}
		}
	}
	return nil
}

// dropColumnFTSIndexesLocked drops table's full-text indexes on a dropped
// column, as DROP COLUMN does with the other indexes on it.
func (c *Catalog) dropColumnFTSIndexesLocked(table, column string) error {
	for name, idx := range c.ftsIndexes {
		if idx == nil || idx.TableName != table {
			continue
		}
		for _, col := range idx.Columns {
			if strings.EqualFold(col, column) {
				if err := c.dropFTSIndexLocked(name, idx); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}

// dropTableSearchIndexesLocked drops the full-text and vector indexes of a
// table being dropped; they stayed behind, so recreating the table with
// the same index (loading a dump again) failed with "already exists".
func (c *Catalog) dropTableSearchIndexesLocked(table string) error {
	for name, idx := range c.ftsIndexes {
		if idx != nil && idx.TableName == table {
			if err := c.dropFTSIndexLocked(name, idx); err != nil {
				return err
			}
		}
	}
	for name, idx := range c.vectorIndexes {
		if idx != nil && idx.TableName == table {
			if err := c.dropVectorIndexLocked(name, idx); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Catalog) SearchFTS(indexName string, query string) ([]int64, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ftsIndex, exists := c.ftsIndexes[indexName]
	if !exists {
		return nil, fmt.Errorf("FTS index %s not found", indexName)
	}

	words := tokenize(query)
	if len(words) == 0 {
		return []int64{}, nil
	}

	// Find rows matching all words (AND logic)
	var result []int64
	first := true

	for _, word := range words {
		word = toLowerFast(word)
		rows, exists := ftsIndex.Index[word]
		if !exists {
			return []int64{}, nil // Word not found, no matches
		}

		if first {
			result = append([]int64{}, rows...)
			first = false
		} else {
			// Intersection
			result = intersectSorted(result, rows)
			if len(result) == 0 {
				return []int64{}, nil
			}
		}
	}

	return result, nil
}

func (c *Catalog) GetFTSIndex(name string) (*FTSIndexDef, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ftsIndex, exists := c.ftsIndexes[name]
	if !exists {
		return nil, fmt.Errorf("FTS index %s not found", name)
	}
	return ftsIndex, nil
}

func (c *Catalog) ListFTSIndexDefs() []FTSIndexDef {
	c.mu.RLock()
	defer c.mu.RUnlock()

	defs := make([]FTSIndexDef, 0, len(c.ftsIndexes))
	for _, idx := range c.ftsIndexes {
		if idx == nil {
			continue
		}
		defs = append(defs, FTSIndexDef{
			Name:      idx.Name,
			TableName: idx.TableName,
			Columns:   cloneStringSlice(idx.Columns),
			KeyName:   idx.KeyName,
			Parser:    idx.Parser,
			Comment:   idx.Comment,
		})
	}
	sort.Slice(defs, func(i, j int) bool {
		return toLowerFast(defs[i].Name) < toLowerFast(defs[j].Name)
	})
	return defs
}

func cloneFTSIndexDef(idx *FTSIndexDef) *FTSIndexDef {
	if idx == nil {
		return nil
	}
	cloned := &FTSIndexDef{
		Name:      idx.Name,
		TableName: idx.TableName,
		Columns:   cloneStringSlice(idx.Columns),
		KeyName:   idx.KeyName,
		Parser:    idx.Parser,
		Comment:   idx.Comment,
	}
	if idx.Index != nil {
		cloned.Index = make(map[string][]int64, len(idx.Index))
		for word, rows := range idx.Index {
			cloned.Index[word] = append([]int64(nil), rows...)
		}
	}
	return cloned
}

func (c *Catalog) ListFTSIndexes() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	names := make([]string, 0, len(c.ftsIndexes))
	for name := range c.ftsIndexes {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// SetFullTextOptions records a FULLTEXT index's WITH PARSER name
// ("ngram"; "" for the word parser), which MATCH tokenizes by, and its
// COMMENT.
func (c *Catalog) SetFullTextOptions(name, parser, comment string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx, ok := c.ftsIndexes[name]
	if !ok {
		return fmt.Errorf("FTS index %s not found", name)
	}
	idx.Parser, idx.Comment = strings.ToLower(parser), comment
	c.invalidateSchemaCache()
	return nil
}

// fullTextColumnTypeError refuses a FULLTEXT key over a column that holds
// no characters, as MySQL does: 3152 for JSON, else 1283 (numbers, dates,
// binary strings, ENUM/SET). Columns without a recorded declared type
// pass, and only MySQL protocol sessions are checked, like
// lobKeyPartError.
func fullTextColumnTypeError(table *TableDef, columns []string) error {
	if !updateSetSequential() {
		return nil
	}
	for _, name := range columns {
		ci := table.GetColumnIndex(name)
		if ci < 0 {
			continue
		}
		col := &table.Columns[ci]
		declared := strings.ToUpper(strings.TrimSpace(col.SQLType))
		if declared == "" {
			continue
		}
		first := declared
		if i := strings.IndexAny(first, "( "); i >= 0 {
			first = first[:i]
		}
		switch first {
		case "CHAR", "VARCHAR", "TINYTEXT", "TEXT", "MEDIUMTEXT", "LONGTEXT", "NCHAR", "NVARCHAR", "CHARACTER", "NATIONAL":
			continue
		case "LONG":
			if !strings.Contains(declared, "VARBINARY") && !strings.Contains(declared, "BYTE") {
				continue
			}
		case "JSON":
			return &KeyDefinitionError{fmt.Sprintf("JSON column '%s' supports indexing only via generated columns on a specified JSON path.", col.Name)} // MySQL's 3152
		}
		return &KeyDefinitionError{fmt.Sprintf("Column '%s' cannot be part of FULLTEXT index", col.Name)} // MySQL's 1283
	}
	return nil
}
