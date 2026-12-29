package catalog

import (
	"encoding/binary"
	"errors"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// Column DDL (ADD/DROP/MODIFY/CHANGE COLUMN, FIRST/AFTER) and its undo
// rewrite every row of a table through one tree. A partitioned table's
// rows live in its partition trees, and those rewrites read the table's
// own tree only: its rows kept their old values while the definition
// changed, so they read back shifted (ADD COLUMN d DEFAULT 7 read NULL,
// DROP COLUMN b read b's value in the next column). rowStoreLocked gives
// them every partition tree as one store.

// partitionedRows is a TreeStore over a partitioned table's partition
// trees. Its keys carry the partition's position as two leading bytes,
// since a row an UPDATE moved to another partition leaves a tombstone of
// its key behind in the first: the same key may be in two trees.
type partitionedRows struct {
	trees []btree.TreeStore
}

var errPartitionedRowsRange = errors.New("partitioned row store scans whole trees only")

// rowStoreLocked is the store a table's row rewrites go through: its tree,
// or every partition tree of a partitioned table.
func (c *Catalog) rowStoreLocked(table *TableDef) (btree.TreeStore, bool) {
	if table == nil || table.Partition == nil {
		tree, ok := c.tableTrees[tableNameOf(table)]
		return tree, ok
	}
	return &partitionedRows{trees: c.tableDataTreesLocked(table)}, true
}

func tableNameOf(table *TableDef) string {
	if table == nil {
		return ""
	}
	return table.Name
}

// rowStoreByNameLocked is rowStoreLocked for the table named name, or its
// tree when the table is gone.
func (c *Catalog) rowStoreByNameLocked(name string) (btree.TreeStore, bool) {
	if table, ok := c.tables[name]; ok {
		return c.rowStoreLocked(table)
	}
	tree, ok := c.tableTrees[name]
	return tree, ok
}

func (p *partitionedRows) split(key []byte) (btree.TreeStore, []byte, error) {
	if len(key) < 2 {
		return nil, nil, btree.ErrKeyNotFound
	}
	i := int(binary.BigEndian.Uint16(key))
	if i >= len(p.trees) {
		return nil, nil, btree.ErrKeyNotFound
	}
	return p.trees[i], key[2:], nil
}

func (p *partitionedRows) Get(key []byte) ([]byte, error) {
	tree, k, err := p.split(key)
	if err != nil {
		return nil, err
	}
	return tree.Get(k)
}

func (p *partitionedRows) Put(key, value []byte) error {
	tree, k, err := p.split(key)
	if err != nil {
		return err
	}
	return tree.Put(k, value)
}

func (p *partitionedRows) Delete(key []byte) error {
	tree, k, err := p.split(key)
	if err != nil {
		return err
	}
	return tree.Delete(k)
}

// PutBatch writes each key's run of consecutive keys of one partition as
// one batch, so the keys of each stay ascending.
func (p *partitionedRows) PutBatch(keys [][]byte, values [][]byte) error {
	for start := 0; start < len(keys); {
		tree, _, err := p.split(keys[start])
		if err != nil {
			return err
		}
		end := start
		var ks, vs [][]byte
		for end < len(keys) && len(keys[end]) >= 2 && binary.BigEndian.Uint16(keys[end]) == binary.BigEndian.Uint16(keys[start]) {
			ks = append(ks, keys[end][2:])
			vs = append(vs, values[end])
			end++
		}
		if err := tree.PutBatch(ks, vs); err != nil {
			return err
		}
		start = end
	}
	return nil
}

func (p *partitionedRows) DeleteBatch(keys [][]byte) error {
	for _, k := range keys {
		if err := p.Delete(k); err != nil && !errors.Is(err, btree.ErrKeyNotFound) {
			return err
		}
	}
	return nil
}

func (p *partitionedRows) Scan(startKey, endKey []byte) (btree.TreeIterator, error) {
	if startKey != nil || endKey != nil {
		return nil, errPartitionedRowsRange
	}
	return &partitionedRowsIter{p: p, at: -1}, nil
}

func (p *partitionedRows) Size() int {
	n := 0
	for _, t := range p.trees {
		n += t.Size()
	}
	return n
}

func (p *partitionedRows) Flush() error {
	for _, t := range p.trees {
		if err := t.Flush(); err != nil {
			return err
		}
	}
	return nil
}

func (p *partitionedRows) RootPageID() uint32 { return 0 }

// partitionedRowsIter scans the partition trees one after another.
type partitionedRowsIter struct {
	p    *partitionedRows
	at   int
	cur  btree.TreeIterator
	err  error
	done bool
}

// advance opens the next tree's scan until one has a row left.
func (it *partitionedRowsIter) advance() bool {
	for {
		if it.cur != nil && it.cur.HasNext() {
			return true
		}
		if it.cur != nil {
			_ = it.cur.Close()
			it.cur = nil
		}
		it.at++
		if it.at >= len(it.p.trees) {
			it.done = true
			return false
		}
		cur, err := it.p.trees[it.at].Scan(nil, nil)
		if err != nil {
			it.err = err
			it.done = true
			return true // Next reports it
		}
		it.cur = cur
	}
}

func (it *partitionedRowsIter) HasNext() bool {
	if it.done {
		return it.err != nil
	}
	return it.advance()
}

func (it *partitionedRowsIter) Next() ([]byte, []byte, error) {
	if it.err != nil {
		err := it.err
		it.err = nil
		return nil, nil, err
	}
	if it.cur == nil && !it.advance() {
		return nil, nil, btree.ErrKeyNotFound
	}
	if it.err != nil {
		return it.Next()
	}
	k, v, err := it.cur.Next()
	if err != nil {
		return nil, nil, err
	}
	key := make([]byte, 2+len(k))
	binary.BigEndian.PutUint16(key, uint16(it.at))
	copy(key[2:], k)
	return key, v, nil
}

func (it *partitionedRowsIter) NextString() (string, []byte, error) {
	k, v, err := it.Next()
	return string(k), v, err
}

func (it *partitionedRowsIter) Close() error {
	if it.cur != nil {
		err := it.cur.Close()
		it.cur = nil
		return err
	}
	return nil
}

func (it *partitionedRowsIter) First() bool { return it.HasNext() }

func (it *partitionedRowsIter) Valid() bool { return !it.done || it.err != nil }
