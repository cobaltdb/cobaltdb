package catalog

import (
	"bytes"
	"fmt"
	"sort"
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
		entries, err := expectedIndexEntries(table, c.indexes[name], trees)
		if err != nil {
			return nil, err
		}
		want := make(map[string][]byte, len(entries))
		for _, e := range entries {
			want[string(e[0])] = e[1]
		}
		missing, stale := 0, 0
		iter, err := idxTree.Scan(nil, nil)
		if err != nil {
			return nil, err
		}
		for iter.HasNext() {
			key, value, err := iter.Next()
			if err != nil {
				iter.Close()
				return nil, err
			}
			rowKey, ok := want[string(key)]
			if !ok || !bytes.Equal(rowKey, value) {
				stale++
				continue
			}
			delete(want, string(key))
		}
		iter.Close()
		missing = len(want)
		if missing > 0 || stale > 0 {
			problems = append(problems, fmt.Sprintf("index %s: %d entries missing, %d entries without a matching row", name, missing, stale))
		}
	}
	return problems, nil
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
