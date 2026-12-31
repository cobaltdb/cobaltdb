package catalog

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
)

// An index rebuild holds its entries in memory up to indexEntryMemBytes
// and in a scratch tree past it (catalog_index_entries.go); the merge then
// reads them back in key order. These tests spill at the first entry.

// TestIndexEntriesSpillMatchesMemory pins that spilled entries merge like
// entries held in memory: unsorted input in many batches, keys kept,
// changed, added and dropped, and of equal keys the last added wins
// across batches. The scratch file is gone once the set is closed.
func TestIndexEntriesSpillMatchesMemory(t *testing.T) {
	defer SetIndexEntryMemBytes(1)()
	dir := t.TempDir()
	c := newTestCatalog(t)
	c.SetScratchPrefix(filepath.Join(dir, "x-"))
	tree, err := btree.NewBTree(c.pool)
	if err != nil {
		t.Fatal(err)
	}
	key := func(i int) []byte { return []byte(fmt.Sprintf("k%06d", i)) }
	const n = 10000
	for i := 0; i < n; i++ {
		if err := tree.Put(key(i), []byte(fmt.Sprint("v", i))); err != nil {
			t.Fatal(err)
		}
	}
	before := IndexEntrySpillCount()
	entries := c.newIndexEntries()
	want := map[string]string{}
	add := func(k []byte, v string) {
		if err := entries.add(k, []byte(v)); err != nil {
			t.Fatal(err)
		}
		want[string(k)] = v
	}
	for i := n + 4999; i >= 0; i-- {
		if i < n && i%2 == 1 {
			continue
		}
		v := fmt.Sprint("v", i)
		if i%3 == 0 {
			v = fmt.Sprint("w", i)
		}
		add(key(i), v)
	}
	add(key(2), "last")
	if IndexEntrySpillCount() != before+1 {
		t.Fatalf("spills = %d, want 1", IndexEntrySpillCount()-before)
	}
	if err := c.replaceTreeEntriesLocked(tree, entries); err != nil {
		t.Fatal(err)
	}
	if !entries.hasDuplicates() {
		t.Fatal("key 2 was added twice, but the set reports no duplicates")
	}
	entries.close()
	got := map[string]string{}
	iter, err := tree.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for iter.HasNext() {
		k, v, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		got[string(k)] = string(v)
	}
	iter.Close()
	if len(got) != len(want) {
		t.Fatalf("tree holds %d keys, want %d", len(got), len(want))
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("key %s = %q, want %q", k, got[k], v)
		}
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("scratch files left: %v", files)
	}
}

// TestIndexRebuildsSpillEntries pins rebuilds whose entries spill: a
// MODIFY's shared-lock rebuild with a fold change, its rollback, and a
// REINDEX keeping a unique index binary because its values collide once
// folded (the duplicates are counted in the scratch tree).
func TestIndexRebuildsSpillEntries(t *testing.T) {
	defer SetIndexEntryMemBytes(1)()
	dir := t.TempDir()
	c := newModifyIndexCatalog(t)
	c.SetScratchPrefix(filepath.Join(dir, "x-"))
	before := IndexEntrySpillCount()
	c.BeginTransaction(1)
	for _, step := range modifyIndexSteps {
		if err := runColumnDDLStep(c, step); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		checkModifiedTable(t, c, "big", step)
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	checkModifiedTable(t, c, "big", "ROLLBACK")
	if IndexEntrySpillCount() == before {
		t.Fatal("no rebuild spilled its entries")
	}

	// A unique index built while its column compared bytes, whose column
	// now folds: its values collide once folded.
	mustExec(t, c, "CREATE TABLE dup (id INTEGER PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_bin, u VARCHAR(10) COLLATE utf8mb4_bin)")
	mustExec(t, c, "CREATE UNIQUE INDEX us ON dup (s)")
	mustExec(t, c, "CREATE UNIQUE INDEX uu ON dup (u)")
	mustExec(t, c, "INSERT INTO dup VALUES (1, 'x', 'p'), (2, 'X', 'q')")
	for i := range c.tables["dup"].Columns[1:] {
		c.tables["dup"].Columns[1+i].Collation = "utf8mb4_0900_ai_ci"
	}
	c.noteCollation(c.tables["dup"].Columns)
	if err := c.Reindex("dup"); err != nil {
		t.Fatal(err)
	}
	if c.indexes["us"].Folded {
		t.Fatal("REINDEX folded a unique index whose values collide once folded")
	}
	if !c.indexes["uu"].Folded {
		t.Fatal("REINDEX did not fold unique index uu")
	}
	for _, table := range []string{"big", "dup"} {
		msgs, err := c.CheckTable(table)
		if err != nil || len(msgs) != 0 {
			t.Fatalf("CHECK TABLE %s = %v, %v", table, msgs, err)
		}
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("scratch files left: %v", files)
	}
}

// treeContents lists a table tree's keys and values, tombstones included.
func treeContents(t *testing.T, c *Catalog, table string) string {
	t.Helper()
	iter, err := c.tableTrees[table].Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	var out string
	for iter.HasNext() {
		k, v, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		out += fmt.Sprintf("%q=%q\n", k, v)
	}
	return out
}

// TestPrimaryKeyRowsSpill pins ADD/DROP PRIMARY KEY with their rows in
// scratch trees (pkRows): rows and tombstones move to their new keys (a
// tombstone whose key a live row takes is dropped), a rollback puts every
// row back under its old key, a duplicate fails with the table unchanged,
// and no scratch file is left once the transactions end.
func TestPrimaryKeyRowsSpill(t *testing.T) {
	defer SetIndexEntryMemBytes(1)()
	dir := t.TempDir()
	c := newColumnDDLCatalog(t)
	c.SetScratchPrefix(filepath.Join(dir, "x-"))
	mustExec(t, c, "INSERT INTO big VALUES (3, 10, 'z'), (4, 40, 'w')")
	mustExec(t, c, "DELETE FROM big WHERE id IN (3, 4)") // tombstones: a = 10 collides
	before := treeContents(t, c, "big")
	spills := IndexEntrySpillCount()

	c.BeginTransaction(1)
	for _, step := range primaryKeySteps[:2] {
		if err := step.run(c); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		checkBigTable(t, c, "big", step.name)
	}
	if got := strings.Count(treeContents(t, c, "big"), "\n"); got != 3 {
		t.Fatalf("after ADD PRIMARY KEY (a) the tree holds %d keys, want 3 (the tombstone of a = 10 dropped)", got)
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if after := treeContents(t, c, "big"); after != before {
		t.Fatalf("after ROLLBACK the tree holds\n%s\nwant\n%s", after, before)
	}
	checkBigTable(t, c, "big", "ROLLBACK")
	if IndexEntrySpillCount() == spills {
		t.Fatal("no primary key change spilled its rows")
	}

	for _, step := range primaryKeySteps {
		if err := step.run(c); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		checkBigTable(t, c, "big", step.name+" (autocommit)")
	}

	mustExec(t, c, "CREATE TABLE dup (id INTEGER PRIMARY KEY, a INTEGER)")
	mustExec(t, c, "INSERT INTO dup VALUES (1, 7), (2, 8), (3, 7)")
	dupBefore := treeContents(t, c, "dup")
	err := c.ReplacePrimaryKey("dup", []string{"a"})
	var dk *DuplicateKeyError
	if !errors.As(err, &dk) || dk.Value != "7" {
		t.Fatalf("ADD PRIMARY KEY over a repeated value: %v, want a duplicate of 7", err)
	}
	if got := treeContents(t, c, "dup"); got != dupBefore {
		t.Fatalf("a failed ADD PRIMARY KEY changed the rows:\n%s", got)
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("scratch files left: %v", files)
	}
}

// TestAlterUndoValuesSpill pins the undo values of MODIFY and DROP COLUMN
// in scratch trees (rowValueLog): a rollback puts every row back, a
// MODIFY failing after its values spilled restores the rows it wrote, and
// no scratch file is left.
func TestAlterUndoValuesSpill(t *testing.T) {
	// No GC: the runtime cleanup closing dropped logs must not hide a
	// missing close.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	defer SetIndexEntryMemBytes(1)()
	dir := t.TempDir()
	c := newColumnDDLCatalog(t)
	c.SetScratchPrefix(filepath.Join(dir, "x-"))
	mustExec(t, c, "CREATE TABLE u (id INTEGER PRIMARY KEY, a INTEGER, s VARCHAR(10))")
	for i := 0; i < 30; i++ {
		var vals []string
		for j := 1; j <= 100; j++ {
			id := i*100 + j
			vals = append(vals, fmt.Sprintf("(%d, %d, 's%d')", id, id%100, id))
		}
		mustExec(t, c, "INSERT INTO u VALUES "+strings.Join(vals, ", "))
	}
	mustExec(t, c, "DELETE FROM u WHERE id = 7") // a tombstone
	mustExec(t, c, "INSERT INTO u VALUES (5000, 300, 'last')")
	before := treeContents(t, c, "u")

	c.BeginTransaction(1)
	for _, step := range []string{
		"ALTER TABLE u MODIFY COLUMN a VARCHAR(10)",
		"ALTER TABLE u DROP COLUMN s",
	} {
		n := IndexEntrySpillCount()
		if err := runColumnDDLStep(c, step); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if IndexEntrySpillCount() == n {
			t.Fatalf("%s did not spill its undo values", step)
		}
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if after := treeContents(t, c, "u"); after != before {
		t.Fatal("ROLLBACK did not put the rows back as they were")
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("scratch files left after ROLLBACK: %v", files)
	}

	// '300' does not fit VARCHAR(2): the last row fails after the others
	// were rewritten (as text) and their old values spilled.
	spills := IndexEntrySpillCount()
	if err := runColumnDDLStep(c, "ALTER TABLE u MODIFY COLUMN a VARCHAR(2)"); err == nil {
		t.Fatal("MODIFY to VARCHAR(2) of 300 succeeded")
	}
	if IndexEntrySpillCount() == spills {
		t.Fatal("the failed MODIFY did not spill its undo values")
	}
	if after := treeContents(t, c, "u"); after != before {
		t.Fatal("a failed MODIFY left rewritten rows")
	}
	if files, _ := os.ReadDir(dir); len(files) != 0 {
		t.Fatalf("scratch files left: %v", files)
	}
}
