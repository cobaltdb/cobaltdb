package catalog

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"sort"
)

// CheckTable verifies a table for CHECK TABLE: every row decodes and every
// secondary index holds exactly the entries its rows call for. It returns
// one message per problem found (none when the table is consistent); an
// index with problems is repaired by REINDEX (or REPAIR TABLE). The check
// holds the catalog and every commit lock, so no write lands while it reads.
func (c *Catalog) CheckTable(tableName string) ([]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	table, err := c.getTableLocked(tableName)
	if err != nil {
		return nil, err
	}
	for i := range c.commitMu {
		c.commitMu[i].Lock()
	}
	defer func() {
		for i := len(c.commitMu) - 1; i >= 0; i-- {
			c.commitMu[i].Unlock()
		}
	}()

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

	type keyed struct {
		key string
		row []interface{}
	}
	var rows []keyed
	for _, tree := range trees {
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return 0, err
		}
		for iter.HasNext() {
			key, data, err := iter.Next()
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
				rows = append(rows, keyed{string(key), row})
			}
		}
		iter.Close()
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].key < rows[j].key })
	h := crc32.NewIEEE()
	for _, r := range rows {
		_, _ = h.Write([]byte(rowKeyForDedup(r.row)))
		_, _ = h.Write([]byte{'\n'})
	}
	return int64(h.Sum32()), nil
}
