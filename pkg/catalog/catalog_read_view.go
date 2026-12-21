package catalog

import (
	"errors"
	"strings"
)

// A REPEATABLE READ transaction's read view, as InnoDB assigns it: not at
// BEGIN but at the transaction's first consistent read (a SELECT that is
// no locking read), so a commit made between START TRANSACTION and that
// read is seen by every read of the transaction (START TRANSACTION WITH
// CONSISTENT SNAPSHOT takes it at once). A table whose definition changed
// after the view was taken (created, truncated, columns or indexes
// changed) cannot be read from it: InnoDB has no history of the new
// definition and fails the read with 1412. Renames keep the definition.

// ErrTableDefinitionChanged is MySQL's 1412 (ER_TABLE_DEF_CHANGED).
var ErrTableDefinitionChanged = errors.New("Table definition has changed, please retry transaction") //nolint:staticcheck // MySQL's message (1412)

// DeferTransactionSnapshot makes the calling goroutine's transaction take
// its read snapshot at its first consistent read (ConsistentReadSnapshot).
func (c *Catalog) DeferTransactionSnapshot() bool {
	ts := c.getCurrentTxn()
	if ts == nil {
		return false
	}
	ts.snapshotOnRead = true
	return true
}

// ConsistentReadSnapshot returns the read snapshot a consistent read of
// the calling goroutine's transaction uses, taking a deferred one now, or
// nil when the transaction has none (read committed). tables names the
// tables the read reads (ReadTables); a table defined after the snapshot
// was taken, by another transaction, fails the read with
// ErrTableDefinitionChanged.
func (c *Catalog) ConsistentReadSnapshot(tables func() []string) (*ReadSnapshot, error) {
	ts := c.getCurrentTxn()
	if ts == nil {
		return nil, nil
	}
	if ts.readSnapshot == nil {
		if !ts.snapshotOnRead {
			return nil, nil
		}
		ts.snapshotOnRead = false
		snap, ok := c.BeginReadSnapshot(nil)
		if !ok {
			return nil, nil // no snapshot (trees with a memory limit): read committed
		}
		ts.readSnapshot = snap
		return snap, nil
	}
	snap := ts.readSnapshot
	if tables != nil {
		for _, name := range tables() {
			if name == "" {
				continue
			}
			lower := strings.ToLower(name)
			v, ok := c.tableDefinedAt.Load(lower)
			if !ok || v.(uint64) <= snap.schemaSeq || ts.ownDefs[lower] {
				continue
			}
			if t, err := c.GetTable(name); err == nil && t != nil && t.Temporary {
				continue // not InnoDB's consistent read
			}
			return nil, ErrTableDefinitionChanged
		}
	}
	return snap, nil
}

// noteTableDefinition records a change of table's definition and returns
// its schema sequence number. A change the calling goroutine's
// transaction makes itself does not hide the table from its snapshot.
func (c *Catalog) noteTableDefinition(table string) uint64 {
	seq := c.schemaSeq.Add(1)
	lower := strings.ToLower(table)
	c.tableDefinedAt.Store(lower, seq)
	if ts := c.getCurrentTxn(); ts != nil && (ts.readSnapshot != nil || ts.snapshotOnRead) {
		if ts.ownDefs == nil {
			ts.ownDefs = map[string]bool{}
		}
		ts.ownDefs[lower] = true
	}
	return seq
}
