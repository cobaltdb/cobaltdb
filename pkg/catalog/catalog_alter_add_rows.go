package catalog

import (
	"fmt"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// ALTER TABLE ADD COLUMN rewrites every row with the new column's value.
// It collected every rewritten row before writing the first and kept a
// copy of every old row for its undo entry (ALTER TABLE always runs in a
// transaction): over 1M rows it peaked at 1.55 GB. The backfill now writes
// its rows addColumnChunk at a time while it scans (the paged tree's scan
// reads on after its last key), and the undo strips the column from the
// rows again (stripRowColumns, undoEntry.stripColumns) instead of
// restoring saved bytes: the backfill decodes and re-encodes each row,
// so stripping gives back the same values with the same version.

const addColumnChunk = 4096

// putRows writes rows (keys ascending) to tree.
func putRows(tree btree.TreeStore, keys, vals [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	return tree.PutBatch(keys, vals)
}

// stripRowColumns rewrites every row of tree holding more than n values
// to its first n, keeping its version.
func stripRowColumns(tree btree.TreeStore, n int) error {
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		return fmt.Errorf("failed to scan table to drop added column: %w", err)
	}
	defer iter.Close()
	var keys, vals [][]byte
	for iter.HasNext() {
		key, value, err := iter.Next()
		if err != nil {
			return fmt.Errorf("failed to read row to drop added column: %w", err)
		}
		vrow, err := decodeVersionedRow(value, n)
		if err != nil {
			return fmt.Errorf("failed to decode row to drop added column: %w", err)
		}
		if len(vrow.Data) <= n {
			continue
		}
		data, err := encodeVersionedRowFull(vrow.Data[:n], vrow.Version)
		if err != nil {
			return fmt.Errorf("failed to encode row to drop added column: %w", err)
		}
		keys = append(keys, append([]byte(nil), key...))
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
