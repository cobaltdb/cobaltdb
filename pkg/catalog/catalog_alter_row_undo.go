package catalog

import (
	"bytes"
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

// Undo buffers keep values encoded as a row (the row codec keeps every
// value's type), less the version object every such encoding ends with
// when it holds no binary value: about 40 bytes a row.
var zeroVersionSuffix = func() []byte {
	enc, err := encodeVersionedRowFull([]interface{}{nil}, RowVersion{})
	if err != nil {
		panic(err)
	}
	return enc[bytes.IndexByte(enc, ']')+1:]
}()

// appendPackedValues appends vals, encoded as a row, to buf: a flag byte
// (1: the zero version object was cut), uvarint length, the bytes.
func appendPackedValues(buf []byte, vals []interface{}) ([]byte, error) {
	enc, err := encodeVersionedRowFull(vals, RowVersion{})
	if err != nil {
		return buf, err
	}
	flag := byte(0)
	if bytes.HasSuffix(enc, zeroVersionSuffix) {
		flag, enc = 1, enc[:len(enc)-len(zeroVersionSuffix)]
	}
	buf = append(buf, flag)
	buf = binary.AppendUvarint(buf, uint64(len(enc)))
	return append(buf, enc...), nil
}

// readPackedValues reads n values appendPackedValues wrote at off,
// returning them and the next offset.
func readPackedValues(buf []byte, off, n int) ([]interface{}, int, error) {
	if off >= len(buf) {
		return nil, 0, errSavedValuesCorrupt
	}
	flag := buf[off]
	off++
	vl, w := binary.Uvarint(buf[off:])
	if w <= 0 || off+w+int(vl) > len(buf) {
		return nil, 0, errSavedValuesCorrupt
	}
	off += w
	enc := buf[off : off+int(vl) : off+int(vl)]
	off += int(vl)
	if flag == 1 {
		enc = append(enc, zeroVersionSuffix...) // a copy: enc has no spare capacity
	}
	vrow, err := decodeVersionedRow(enc, n)
	if err != nil || len(vrow.Data) != n {
		return nil, 0, errSavedValuesCorrupt
	}
	return vrow.Data, off, nil
}

// savedColumnValues holds the old values at positions of the rows a
// MODIFY rewrote (appendPackedValues), by row key in a rowValueLog.
type savedColumnValues struct {
	positions []int // the positions saved
	n         int   // the table's column count
	log       *rowValueLog
}

// pack encodes row's values at the saved positions, to keep with keep
// once the row is known to change.
func (s *savedColumnValues) pack(row []interface{}) ([]byte, error) {
	vals := make([]interface{}, len(s.positions))
	for i, p := range s.positions {
		vals[i] = row[p]
	}
	return appendPackedValues(nil, vals)
}

func (s *savedColumnValues) keep(key, packed []byte) error { return s.log.add(key, packed) }

// empty reports whether no row was kept.
func (s *savedColumnValues) empty() bool { return s == nil || s.log.empty() }

func (s *savedColumnValues) close() {
	if s != nil {
		s.log.close()
	}
}

var errSavedValuesCorrupt = errors.New("saved column values are corrupt")

// restore writes the saved values back into their rows, addColumnChunk
// rows at a time. Setting values is idempotent, so a row the rewrite did
// not reach yet is rewritten unchanged.
func (s *savedColumnValues) restore(tree btree.TreeStore) error {
	var keys, vals [][]byte
	err := s.log.each(func(key, packed []byte) error {
		saved, _, err := readPackedValues(packed, 0, len(s.positions))
		if err != nil {
			return err
		}
		cur, err := tree.Get(key)
		if err != nil {
			if errors.Is(err, btree.ErrKeyNotFound) {
				return nil
			}
			return fmt.Errorf("failed to read row to restore column values: %w", err)
		}
		vrow, err := decodeVersionedRow(cur, s.n)
		if err != nil {
			return fmt.Errorf("failed to decode row to restore column values: %w", err)
		}
		for i, p := range s.positions {
			vrow.Data[p] = saved[i]
		}
		data, err := encodeVersionedRowFull(vrow.Data, vrow.Version)
		if err != nil {
			return fmt.Errorf("failed to encode row to restore column values: %w", err)
		}
		keys = append(keys, append([]byte(nil), key...))
		vals = append(vals, data)
		if len(keys) == addColumnChunk {
			if err := putRows(tree, keys, vals); err != nil {
				return err
			}
			keys, vals = nil, nil
		}
		return nil
	})
	if err != nil {
		return err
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
