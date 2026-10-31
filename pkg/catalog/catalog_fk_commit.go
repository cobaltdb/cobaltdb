package catalog

import (
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// Foreign keys under concurrent transactions. A child row's parent is
// checked when the statement runs and a parent's children when it is
// deleted or updated, each against committed rows. Two transactions could
// pass both checks: one inserting a child of a parent the other deletes
// (the child committed after the delete; or the delete committed after the
// child, its cascade or RESTRICT never having seen the child). The result
// was a child row without its parent.
//
// Child side: a buffered child write adds the parent row it found to the
// transaction's read set, so commit validation fails when the parent
// changed or went away meanwhile, and the commit locks the parent key's
// shard. Parent side: the transaction notes, per child table, the table's
// commit count before it looked for children (fkChildScan); its COMMIT
// looks again when the count moved and fails with a conflict if a
// committed child still references a value it deleted or changed. The
// parent key's shard, which both commits lock, orders them.

// fkChildScan is a parent-side check to repeat at COMMIT.
type fkChildScan struct {
	table   *TableDef
	tree    btree.TreeStore
	cols    []int
	values  []interface{}
	commits uint64
}

// noteCommittedTables counts a commit of each table ts wrote.
func (c *Catalog) noteCommittedTables(ts *catalogTxnState) {
	seen := map[string]bool{}
	for _, pw := range ts.pendingWrites {
		name := strings.ToLower(logicalTreeName(pw.TreeName))
		if !seen[name] {
			seen[name] = true
			c.applyGuardFor(name).commits.Add(1)
		}
	}
}

// noteFKChildScan records a parent-side check of children in table (FK
// columns cols holding values) for a buffered transaction. Call it before
// reading the children.
func (c *Catalog) noteFKChildScan(ts *catalogTxnState, table *TableDef, tree btree.TreeStore, cols []int, values []interface{}) {
	if ts == nil || !ts.txnActive || tree == nil || !c.isBufferedMode() {
		return
	}
	ts.fkChildScans = append(ts.fkChildScans, fkChildScan{
		table:   table,
		tree:    tree,
		cols:    append([]int(nil), cols...),
		values:  append([]interface{}(nil), values...),
		commits: c.applyGuardFor(strings.ToLower(table.Name)).commits.Load(),
	})
}

// fkChildrenAppeared reports whether a child table got, since ts looked, a
// committed row referencing a value ts deleted or changed (and ts does not
// rewrite that row itself). Callers hold the commit shards.
func (c *Catalog) fkChildrenAppeared(ts *catalogTxnState) bool {
	for _, scan := range ts.fkChildScans {
		if c.applyGuardFor(strings.ToLower(scan.table.Name)).commits.Load() == scan.commits {
			continue
		}
		own := ts.getPendingWriteMap()[scan.table.Name]
		iter, err := scan.tree.Scan(nil, nil)
		if err != nil {
			return true
		}
		found := false
		for iter.HasNext() {
			key, data, err := iter.Next()
			if err != nil {
				found = true
				break
			}
			if _, mine := own[string(key)]; mine {
				continue
			}
			row, live, err := decodeLiveRow(data, len(scan.table.Columns))
			if err != nil || !live {
				continue
			}
			match := true
			for i, col := range scan.cols {
				if col >= len(row) || row[col] == nil || compareValues(row[col], scan.values[i]) != 0 {
					match = false
					break
				}
			}
			if match {
				found = true
				break
			}
		}
		iter.Close()
		if found {
			return true
		}
	}
	return false
}

// referencedRowLocated is referencedRowFoundByPK returning the parent's key
// and committed value (data nil when the row is a pending write of ts).
func referencedRowLocated(refTable *TableDef, refTree btree.TreeStore, pending map[string]PendingWrite, refColumns []string, values []interface{}) (string, []byte, bool) {
	if refTable.Partition != nil || len(refColumns) != len(refTable.PrimaryKey) {
		return "", nil, false
	}
	probe := make([]interface{}, len(refTable.Columns))
	for i, col := range refColumns {
		if !containsFold(refTable.PrimaryKey, col) {
			return "", nil, false
		}
		colIdx := refTable.GetColumnIndex(col)
		if colIdx < 0 || values[i] == nil {
			return "", nil, false
		}
		v, ok := coerceValueForColumnType(values[i], refTable.Columns[colIdx].Type)
		if !ok {
			return "", nil, false
		}
		probe[colIdx] = v
	}
	key, ok := buildCompositePK(refTable, probe)
	if !ok {
		return "", nil, false
	}
	if _, isPending := pending[key]; isPending {
		return key, nil, true
	}
	data, err := refTree.Get([]byte(key))
	if err != nil {
		return "", nil, false
	}
	return key, data, true
}

// lockParentRead adds the parent row a buffered child write references to
// ts's read set (child side, above). Parents referenced by other columns
// than their primary key, or written by ts itself, are not added.
func (c *Catalog) lockParentRead(ts *catalogTxnState, refTable *TableDef, refTree btree.TreeStore, pending map[string]PendingWrite, refColumns []string, values []interface{}) {
	if ts == nil || !ts.txnActive || !c.isBufferedMode() {
		return
	}
	key, data, ok := referencedRowLocated(refTable, refTree, pending, refColumns, values)
	if !ok || data == nil {
		return
	}
	c.recordManagerReadTs(ts, refTable.Name, key, data, refTree)
}

// readsInWriteShard reports whether every key in ts's read set shares the
// commit-lock shard of its single pending write, so the single-row commit
// fast path (which locks only that shard) validates reads under their
// lock: a child row's parent read must be validated under the parent
// key's lock, which a concurrent delete of the parent holds.
func (c *Catalog) readsInWriteShard(ts *catalogTxnState) bool {
	if len(ts.readValues) == 0 {
		return true
	}
	pw := ts.pendingWrites[0]
	shard := c.commitLockIdx(pw.TreeName, pw.Key)
	for wk := range ts.readValues {
		if c.commitLockIdx(wk.TreeName, wk.Key) != shard {
			return false
		}
	}
	return true
}
