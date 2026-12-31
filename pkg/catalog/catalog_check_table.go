package catalog

import (
	"bytes"
	"fmt"
	"sort"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// CheckTable verifies a table for CHECK TABLE: every row decodes and every
// secondary index holds exactly the entries its rows call for. It returns
// one message per problem found (none when the table is consistent); an
// index with problems is repaired by REINDEX (or REPAIR TABLE).
//
// It reads with the table marked (beginTableDDL: no DML statement, direct
// write or commit touching the table runs) under the shared catalog lock,
// so the rows and index entries it compares do not move while plain reads
// of every table, and writes of other tables, go on: the exclusive catalog
// lock it held made each read of the server wait for the whole check
// (TestCheckTableDoesNotBlockReads), and the commit locks it held then
// every commit. VACUUM may still drop expired tombstones meanwhile, which
// have no index entries.
func (c *Catalog) CheckTable(tableName string) ([]string, error) {
	endDDL := c.beginTableDDL(tableName)
	defer endDDL(false)
	c.mu.RLock()
	defer c.mu.RUnlock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return nil, err
	}
	if checkTableHook != nil {
		checkTableHook()
	}
	trees := c.tableDataTreesLocked(table)
	var problems []string
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return nil, err
		}
		for iter.HasNext() {
			key, data, err := iter.Next()
			if err != nil {
				iter.Close()
				return nil, err
			}
			if _, _, err := decodeLiveRow(data, len(table.Columns)); err != nil {
				problems = append(problems, fmt.Sprintf("row %q cannot be decoded: %v", key, err))
			}
		}
		iter.Close()
		misplaced, err := misplacedPrimaryKeyProblems(table, tree)
		if err != nil {
			return nil, err
		}
		problems = append(problems, misplaced...)
	}
	if len(problems) > 0 {
		return problems, nil
	}

	names := make([]string, 0)
	for name, idx := range c.indexes {
		if idx.TableName == table.Name {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	for _, name := range names {
		idxTree := c.indexTrees[name]
		if idxTree == nil {
			problems = append(problems, fmt.Sprintf("index %s has no data", name))
			continue
		}
		missing, stale, err := c.compareIndexEntries(table, c.indexes[name], trees, idxTree)
		if err != nil {
			return nil, err
		}
		if missing > 0 || stale > 0 {
			problems = append(problems, fmt.Sprintf("index %s: %d entries missing, %d entries without a matching row", name, missing, stale))
		}
	}
	return problems, nil
}

// compareIndexEntries compares an index tree with the entries its table's
// rows give, both read in key order (the expected ones from an
// indexEntries set, spilled past indexEntryMemBytes, so a check holds a
// bounded amount of memory): missing counts expected entries the tree
// lacks or holds with another row key, stale the tree's entries no row
// gives as they are.
func (c *Catalog) compareIndexEntries(table *TableDef, idxDef *IndexDef, trees []btree.TreeStore, idxTree btree.TreeStore) (missing, stale int, err error) {
	entries, err := c.collectIndexEntries(table, idxDef, trees)
	if err != nil {
		return 0, 0, err
	}
	defer entries.close()
	r, err := entries.reader()
	if err != nil {
		return 0, 0, err
	}
	defer r.close()
	want, ok, err := r.next()
	if err != nil {
		return 0, 0, err
	}
	iter, err := idxTree.Scan(nil, nil)
	if err != nil {
		return 0, 0, err
	}
	defer iter.Close()
	for iter.HasNext() {
		key, value, err := iter.Next()
		if err != nil {
			return 0, 0, err
		}
		if key == nil {
			break
		}
		for ok && bytes.Compare(want[0], key) < 0 {
			missing++
			if want, ok, err = r.next(); err != nil {
				return 0, 0, err
			}
		}
		if !ok || !bytes.Equal(want[0], key) {
			stale++
			continue
		}
		if !bytes.Equal(want[1], value) {
			stale++
			missing++
		}
		if want, ok, err = r.next(); err != nil {
			return 0, 0, err
		}
	}
	for ok {
		missing++
		if _, ok, err = r.next(); err != nil {
			return 0, 0, err
		}
	}
	return missing, stale, nil
}

// checkTableHook, when set by a test, runs once CheckTable holds its locks.
var checkTableHook func()

// TableChecksum returns a checksum of a table's live rows for CHECKSUM
// TABLE: a CRC-32 over the rows in primary key order. Equal tables have
// equal checksums; the value is not MySQL's.
func (c *Catalog) TableChecksum(tableName string) (int64, error) {
	c.mu.RLock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		c.mu.RUnlock()
		return 0, err
	}
	trees := c.tableDataTreesLocked(table)
	c.mu.RUnlock()

	layout := newChecksumLayout(table)
	var sum uint32
	var buf []byte
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return 0, err
		}
		for iter.HasNext() {
			_, data, err := iter.Next()
			if err != nil {
				iter.Close()
				return 0, err
			}
			row, live, err := decodeLiveRow(data, len(table.Columns))
			if err != nil {
				iter.Close()
				return 0, err
			}
			if live {
				var crc uint32
				crc, buf = layout.rowChecksum(row, buf)
				sum += crc
			}
		}
		iter.Close()
	}
	return int64(sum), nil
}
