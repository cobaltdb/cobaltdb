package catalog

import (
	"bytes"
	"fmt"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// Commit-time UNIQUE validation.
//
// The statement-level UNIQUE check (checkUniqueConstraintsSnapshot) only sees
// committed data plus the transaction's own pending writes, so two concurrent
// transactions inserting the same value both pass it. Without a second check
// at commit, both commits land and the constraint is silently violated (the
// PRIMARY KEY is safe only because the B-tree is keyed on it).
//
// The commit path therefore re-validates every unique value the transaction
// writes, while holding commit locks that make the check atomic with the
// apply:
//   - unique indexes: the index key is already a commit-lock key, so the
//     committed index entry is checked under that shard;
//   - UNIQUE columns without a unique index: a synthetic lock key per
//     (table, column, value) serializes writers of the same value, and the
//     committed table tree is scanned for a live duplicate.

// uniqueColumnCommitCheck collects, for one table tree and one UNIQUE column
// not covered by a unique index, the values this transaction writes.
type uniqueColumnCommitCheck struct {
	treeName string
	numCols  int
	colIdx   int
	colName  string
	// values maps typeTaggedKey(value) -> the value, for rows this
	// transaction leaves live.
	values map[string]interface{}
}

type uniqueCommitSnapshot struct {
	columnChecks []*uniqueColumnCommitCheck
	// uniqueIndexes maps unique index name -> its logical table name.
	uniqueIndexes map[string]string
	// lockKeys are synthetic (tree, key) commit-lock pairs for column checks.
	lockKeys [][2]string
}

func uniqueColumnLockTree(table, column string) string {
	return "\x00unique:" + table + "." + strings.ToLower(column)
}

// snapshotUniqueChecksForCommit captures, under Catalog.mu, the UNIQUE
// constraints touched by the transaction's pending writes. It returns nil
// when no pending write touches a table with a UNIQUE column or index.
func (c *Catalog) snapshotUniqueChecksForCommit(ts *catalogTxnState) *uniqueCommitSnapshot {
	if ts == nil || ts.pendingLen() == 0 {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()

	var snap *uniqueCommitSnapshot
	ensure := func() *uniqueCommitSnapshot {
		if snap == nil {
			snap = &uniqueCommitSnapshot{uniqueIndexes: make(map[string]string)}
		}
		return snap
	}

	for treeName, writes := range ts.getPendingWriteMap() {
		logical := logicalTreeName(treeName)
		table, ok := c.tables[logical]
		if !ok || table == nil {
			continue
		}

		// Unique indexes on this table, and the columns they already cover.
		coveredCols := make(map[string]bool)
		for name, def := range c.indexes {
			if def == nil || !def.Unique || def.TableName != logical {
				continue
			}
			ensure().uniqueIndexes[name] = logical
			if len(def.Columns) == 1 && !def.prefixKeyed() {
				coveredCols[strings.ToLower(def.Columns[0])] = true
			}
		}

		for colIdx, col := range table.Columns {
			if !col.Unique || coveredCols[strings.ToLower(col.Name)] {
				continue
			}
			check := &uniqueColumnCommitCheck{
				treeName: treeName,
				numCols:  len(table.Columns),
				colIdx:   colIdx,
				colName:  col.Name,
				values:   make(map[string]interface{}),
			}
			for _, pw := range writes.all() {
				row, live, err := decodeLiveRow(pw.Value, len(table.Columns))
				if err != nil || !live || len(row) <= colIdx || row[colIdx] == nil {
					continue
				}
				tagged := typeTaggedKey(row[colIdx])
				check.values[tagged] = row[colIdx]
			}
			if len(check.values) == 0 {
				continue
			}
			s := ensure()
			s.columnChecks = append(s.columnChecks, check)
			lockTree := uniqueColumnLockTree(logical, col.Name)
			for tagged := range check.values {
				s.lockKeys = append(s.lockKeys, [2]string{lockTree, tagged})
			}
		}
	}
	return snap
}

// validateUniqueAtCommit runs while the caller holds every commit-lock shard
// for the transaction's writes, its unique index keys, and snap.lockKeys.
func (c *Catalog) validateUniqueAtCommit(ts *catalogTxnState, snap *uniqueCommitSnapshot, idxPuts map[string][][]byte, idxPutVals map[string][][]byte, indexTrees map[string]btree.TreeStore) error {
	return c.validateUniqueAtCommitPuts(ts, snap, func(idxName string, fn func(key, val []byte) error) error {
		vals := idxPutVals[idxName]
		for i, key := range idxPuts[idxName] {
			if err := fn(key, vals[i]); err != nil {
				return err
			}
		}
		return nil
	}, indexTrees)
}

// validateUniqueAtCommitPuts is validateUniqueAtCommit with the index puts
// given by eachPut (a spilled transaction streams them, commitSpilled).
func (c *Catalog) validateUniqueAtCommitPuts(ts *catalogTxnState, snap *uniqueCommitSnapshot, eachPut func(idxName string, fn func(key, val []byte) error) error, indexTrees map[string]btree.TreeStore) error {
	if snap == nil {
		return nil
	}
	pending := ts.getPendingWriteMap()

	// Unique indexes: a committed entry for the same key that points at a
	// different row, which this transaction does not itself rewrite, is a
	// duplicate committed by a concurrent transaction.
	for idxName, table := range snap.uniqueIndexes {
		tree := indexTrees[idxName]
		if tree == nil {
			continue
		}
		err := eachPut(idxName, func(key, val []byte) error {
			existing, err := tree.Get(key)
			if err != nil {
				return nil // not present (or unreadable): no committed duplicate
			}
			if bytes.Equal(existing, val) || rowRewrittenByTxn(pending, table, string(existing)) {
				return nil
			}
			return fmt.Errorf("%w: %w", txn.ErrConflict, duplicateIndexError(table, nil, idxName, string(key)))
		})
		if err != nil {
			return err
		}
	}

	// UNIQUE columns without an index: scan the committed tree for a live row
	// that holds one of our values and that this transaction does not rewrite.
	for _, check := range snap.columnChecks {
		tree, ok := ts.treeCache[check.treeName]
		if !ok || tree == nil {
			continue
		}
		ours := pending[check.treeName]
		iter, err := tree.Scan(nil, nil)
		if err != nil {
			return fmt.Errorf("failed to scan %s for UNIQUE validation: %w", check.treeName, err)
		}
		for iter.HasNext() {
			k, data, err := iter.Next()
			if err != nil {
				iter.Close()
				return fmt.Errorf("failed to read %s during UNIQUE validation: %w", check.treeName, err)
			}
			if rewritten := ours.has(string(k)); rewritten {
				continue
			}
			row, live, err := decodeLiveRow(data, check.numCols)
			if err != nil {
				iter.Close()
				return fmt.Errorf("failed to decode %s during UNIQUE validation: %w", check.treeName, err)
			}
			if !live || len(row) <= check.colIdx || row[check.colIdx] == nil {
				continue
			}
			if _, dup := check.values[typeTaggedKey(row[check.colIdx])]; dup {
				iter.Close()
				return fmt.Errorf("%w: %w", txn.ErrConflict, duplicateColumnError(logicalTreeName(check.treeName), check.colName, row[check.colIdx]))
			}
		}
		iter.Close()
	}
	return nil
}

// rowRewrittenByTxn reports whether the transaction has a pending write for
// the given row key in any tree of the logical table (partitions included).
func rowRewrittenByTxn(pending map[string]*pendingTreeWrites, table, rowKey string) bool {
	for treeName, writes := range pending {
		if logicalTreeName(treeName) != table {
			continue
		}
		if ok := writes.has(rowKey); ok {
			return true
		}
	}
	return false
}
