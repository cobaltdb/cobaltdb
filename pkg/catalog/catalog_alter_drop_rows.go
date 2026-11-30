package catalog

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// ALTER TABLE DROP COLUMN rewrites every row without the column. It
// collected every rewritten row before writing the first and kept a copy
// of every old row for its undo entry (ALTER TABLE always runs in a
// transaction): like ADD COLUMN before it, twice the table in memory. The
// rows are now written addColumnChunk at a time while the scan goes on,
// and the undo keeps only what the rewrite loses, each row's key and
// dropped value, packed into one buffer (droppedColumnValues), which
// puts the value back into the row (the rewrite decodes and re-encodes
// each row, so the restored row has the same values and version).

// droppedColumnValues holds the keys and dropped values of the rows a
// DROP COLUMN rewrote, in scan order: uvarint count of the row's values
// before the drop, uvarint key length, key, uvarint value length, value
// encoded as a one-value row. The count tells a rewritten row (one value
// fewer) from one the rewrite never wrote, so restoring is safe for any
// prefix of the entries and idempotent.
type droppedColumnValues struct {
	col int    // the dropped column's position
	n   int    // the table's column count before the drop
	buf []byte // the entries
}

func (d *droppedColumnValues) add(key []byte, count int, v interface{}) error {
	enc, err := encodeVersionedRowFull([]interface{}{v}, RowVersion{})
	if err != nil {
		return err
	}
	d.buf = binary.AppendUvarint(d.buf, uint64(count))
	d.buf = binary.AppendUvarint(d.buf, uint64(len(key)))
	d.buf = append(d.buf, key...)
	d.buf = binary.AppendUvarint(d.buf, uint64(len(enc)))
	d.buf = append(d.buf, enc...)
	return nil
}

var errDroppedValuesCorrupt = errors.New("dropped column values are corrupt")

// next reads the entry at off: the row's value count, its key, the
// encoded value and the next offset.
func (d *droppedColumnValues) next(off int) (count int, key, enc []byte, end int, err error) {
	cnt, w := binary.Uvarint(d.buf[off:])
	if w <= 0 {
		return 0, nil, nil, 0, errDroppedValuesCorrupt
	}
	off += w
	kl, w := binary.Uvarint(d.buf[off:])
	if w <= 0 || off+w+int(kl) > len(d.buf) {
		return 0, nil, nil, 0, errDroppedValuesCorrupt
	}
	off += w
	key = d.buf[off : off+int(kl)]
	off += int(kl)
	vl, w := binary.Uvarint(d.buf[off:])
	if w <= 0 || off+w+int(vl) > len(d.buf) {
		return 0, nil, nil, 0, errDroppedValuesCorrupt
	}
	off += w
	return int(cnt), key, d.buf[off : off+int(vl)], off + int(vl), nil
}

// restore puts the dropped value back into every row the rewrite wrote,
// addColumnChunk rows at a time.
func (d *droppedColumnValues) restore(tree btree.TreeStore) error {
	var keys, vals [][]byte
	for off := 0; off < len(d.buf); {
		count, key, enc, end, err := d.next(off)
		if err != nil {
			return err
		}
		off = end
		cur, err := tree.Get(key)
		if err != nil {
			if errors.Is(err, btree.ErrKeyNotFound) {
				continue
			}
			return fmt.Errorf("failed to read row to restore dropped column: %w", err)
		}
		vrow, err := decodeVersionedRow(cur, d.n-1)
		if err != nil {
			return fmt.Errorf("failed to decode row to restore dropped column: %w", err)
		}
		if len(vrow.Data) != count-1 {
			continue // not rewritten (or restored already)
		}
		one, err := decodeVersionedRow(enc, 1)
		if err != nil || len(one.Data) != 1 {
			return errDroppedValuesCorrupt
		}
		row := make([]interface{}, 0, len(vrow.Data)+1)
		row = append(row, vrow.Data[:d.col]...)
		row = append(row, one.Data[0])
		row = append(row, vrow.Data[d.col:]...)
		data, err := encodeVersionedRowFull(row, vrow.Version)
		if err != nil {
			return fmt.Errorf("failed to encode row to restore dropped column: %w", err)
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

// dropRowColumn rewrites every row of tree holding a value at position
// col without it, addColumnChunk rows at a time, recording what it drops
// in d.
func dropRowColumn(tree btree.TreeStore, d *droppedColumnValues) error {
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return fmt.Errorf("failed to scan table for ALTER TABLE DROP COLUMN backfill: %w", err)
	}
	defer iter.Close()
	var keys, vals [][]byte
	flush := func() error {
		if err := putRows(tree, keys, vals); err != nil {
			return fmt.Errorf("failed to update row after column drop: %w", err)
		}
		keys, vals = nil, nil
		return nil
	}
	for iter.HasNext() {
		key, valueData, err := iter.Next()
		if err != nil {
			return fmt.Errorf("failed to read row during ALTER TABLE DROP COLUMN backfill: %w", err)
		}
		// Decode through the versioned path and re-encode the VersionedRow
		// (mirroring ADD COLUMN). Marshalling the bare data array instead
		// discarded created_at/deleted_at: soft-deleted tombstones came back
		// live (resurrected rows, index desync) and live rows lost their
		// CreatedAt (broken AS OF temporal queries).
		vrow, err := decodeVersionedRow(valueData, d.n)
		if err != nil {
			return fmt.Errorf("failed to decode row during ALTER TABLE DROP COLUMN: %w", err)
		}
		row := vrow.Data // at least d.n values: the decoder pads
		if err := d.add(key, len(row), row[d.col]); err != nil {
			return fmt.Errorf("failed to keep dropped value during ALTER TABLE DROP COLUMN: %w", err)
		}
		vrow.Data = append(row[:d.col:d.col], row[d.col+1:]...)
		newData, err := encodeVersionedRowFull(vrow.Data, vrow.Version)
		if err != nil {
			return fmt.Errorf("failed to encode row during ALTER TABLE DROP COLUMN: %w", err)
		}
		keys = append(keys, append([]byte(nil), key...))
		vals = append(vals, newData)
		if len(keys) == addColumnChunk {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	return flush()
}
