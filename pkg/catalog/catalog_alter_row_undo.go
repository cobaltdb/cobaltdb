package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// ALTER TABLE MODIFY and FIRST/AFTER (MoveColumn) collected every
// rewritten row, and a copy of every old row for the undo entry, before
// writing the first. They now write their rows addColumnChunk at a time
// while they scan, and keep for the undo only what the rewrite loses:
// MODIFY the old values at the positions it changes (savedColumnValues),
// MoveColumn nothing (the undo moves the values back, permuteRowColumns).
// A failure during the scan puts the written rows back the same way.

// savedColumnValues holds the key and old values at positions of the rows
// a MODIFY rewrote, in scan order: uvarint key length, key, uvarint
// length, the values encoded as a row.
type savedColumnValues struct {
	positions []int  // the positions saved
	n         int    // the table's column count
	buf       []byte // the entries
}

func (s *savedColumnValues) add(key []byte, row []interface{}) error {
	vals := make([]interface{}, len(s.positions))
	for i, p := range s.positions {
		vals[i] = row[p]
	}
	enc, err := encodeVersionedRowFull(vals, RowVersion{})
	if err != nil {
		return err
	}
	s.buf = binary.AppendUvarint(s.buf, uint64(len(key)))
	s.buf = append(s.buf, key...)
	s.buf = binary.AppendUvarint(s.buf, uint64(len(enc)))
	s.buf = append(s.buf, enc...)
	return nil
}

var errSavedValuesCorrupt = errors.New("saved column values are corrupt")

// restore writes the saved values back into their rows, addColumnChunk
// rows at a time. Setting values is idempotent, so a row the rewrite did
// not reach yet is rewritten unchanged.
func (s *savedColumnValues) restore(tree btree.TreeStore) error {
	var keys, vals [][]byte
	for off := 0; off < len(s.buf); {
		kl, w := binary.Uvarint(s.buf[off:])
		if w <= 0 || off+w+int(kl) > len(s.buf) {
			return errSavedValuesCorrupt
		}
		off += w
		key := s.buf[off : off+int(kl)]
		off += int(kl)
		vl, w := binary.Uvarint(s.buf[off:])
		if w <= 0 || off+w+int(vl) > len(s.buf) {
			return errSavedValuesCorrupt
		}
		off += w
		enc := s.buf[off : off+int(vl)]
		off += int(vl)
		saved, err := decodeVersionedRow(enc, len(s.positions))
		if err != nil || len(saved.Data) != len(s.positions) {
			return errSavedValuesCorrupt
		}
		cur, err := tree.Get(key)
		if err != nil {
			if errors.Is(err, btree.ErrKeyNotFound) {
				continue
			}
			return fmt.Errorf("failed to read row to restore column values: %w", err)
		}
		vrow, err := decodeVersionedRow(cur, s.n)
		if err != nil {
			return fmt.Errorf("failed to decode row to restore column values: %w", err)
		}
		for i, p := range s.positions {
			vrow.Data[p] = saved.Data[i]
		}
		data, err := encodeVersionedRowFull(vrow.Data, vrow.Version)
		if err != nil {
			return fmt.Errorf("failed to encode row to restore column values: %w", err)
		}
		keys = append(keys, key)
		vals = append(vals, data)
		if len(keys) == addColumnChunk {
			if err := putRows(tree, keys, vals); err != nil {
				return err
			}
			keys, vals = nil, nil
		}
	}
	return putRows(tree, keys, vals)
}

// permuteRowColumns rewrites the first limit rows of tree (every row when
// limit < 0), in scan order, with values[i] = old[order[i]] (values past
// the old row are NULL), addColumnChunk rows at a time. It returns how
// many rows it wrote.
func permuteRowColumns(tree btree.TreeStore, order []int, n, limit int) (int, error) {
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return 0, fmt.Errorf("failed to scan table to move column: %w", err)
	}
	defer iter.Close()
	written, seen := 0, 0
	var keys, vals [][]byte
	flush := func() error {
		if err := putRows(tree, keys, vals); err != nil {
			return fmt.Errorf("failed to rewrite row to move column: %w", err)
		}
		written += len(keys)
		keys, vals = nil, nil
		return nil
	}
	for iter.HasNext() && (limit < 0 || seen < limit) {
		key, data, err := iter.Next()
		if err != nil {
			return written, fmt.Errorf("failed to read row to move column: %w", err)
		}
		seen++
		vrow, err := decodeVersionedRow(data, n)
		if err != nil {
			return written, fmt.Errorf("failed to decode row to move column: %w", err)
		}
		values := make([]interface{}, len(order))
		for i, old := range order {
			if old < len(vrow.Data) {
				values[i] = vrow.Data[old]
			}
		}
		newData, err := encodeVersionedRowFull(values, vrow.Version)
		if err != nil {
			return written, fmt.Errorf("failed to encode row to move column: %w", err)
		}
		keys = append(keys, append([]byte(nil), key...))
		vals = append(vals, newData)
		if len(keys) == addColumnChunk {
			if err := flush(); err != nil {
				return written, err
			}
		}
	}
	return written, flush()
}

// inverseOrder is the permutation undoing order.
func inverseOrder(order []int) []int {
	inv := make([]int, len(order))
	for i, old := range order {
		inv[old] = i
	}
	return inv
}
