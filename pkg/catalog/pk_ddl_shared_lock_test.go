package catalog

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// ADD/DROP PRIMARY KEY rewrite every row under its new key and rebuild
// the table's indexes under the shared catalog lock, publishing the new
// key under the exclusive one (alterTablePrimaryKey through
// runColumnDDL), as column DDL does.

type primaryKeyStep struct {
	name string
	run  func(c *Catalog) error
}

var primaryKeySteps = []primaryKeyStep{
	{"DROP PRIMARY KEY", func(c *Catalog) error { return c.AlterTablePrimaryKey("big", nil) }},
	{"ADD PRIMARY KEY (a)", func(c *Catalog) error { return c.AlterTablePrimaryKey("big", []string{"a"}) }},
	{"DROP PRIMARY KEY, ADD PRIMARY KEY (id, a)", func(c *Catalog) error { return c.ReplacePrimaryKey("big", []string{"id", "a"}) }},
}

// checkBigTable checks big's rows, a lookup through its index and CHECK
// TABLE, which compares every index entry with the rows.
func checkBigTable(t *testing.T, c *Catalog, table, after string) {
	t.Helper()
	res := mustExec(t, c, "SELECT * FROM "+table+" ORDER BY id")
	if got := fmt.Sprint(res.Rows); got != "[[1 10 x] [2 20 y]]" {
		t.Fatalf("after %s: rows %s", after, got)
	}
	res = mustExec(t, c, "SELECT id FROM "+table+" WHERE a = 20")
	if got := fmt.Sprint(res.Rows); got != "[[2]]" {
		t.Fatalf("after %s: lookup by a = %s", after, got)
	}
	msgs, err := c.CheckTable(table)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("after %s: CHECK TABLE %s = %v, %v", after, table, msgs, err)
	}
}

// TestPrimaryKeyDDLDoesNotBlockReads pins that the row and index rewrite
// of ADD/DROP PRIMARY KEY runs under the shared catalog lock: it held the
// exclusive one, so a read of any other table waited for it (2.2 s for
// 200,000 rows with one index).
func TestPrimaryKeyDDLDoesNotBlockReads(t *testing.T) {
	c := newColumnDDLCatalog(t)
	t.Cleanup(func() { columnDDLSharedHook = nil })
	for _, step := range primaryKeySteps {
		var ran, finished atomic.Bool
		var readErr error
		var hookKeys string
		columnDDLSharedHook = func() {
			ran.Store(true)
			hookKeys = bigRowKeys(t, c)
			ok, err := readWithin(t, c, 5*time.Second)
			finished.Store(ok)
			readErr = err
		}
		err := step.run(c)
		columnDDLSharedHook = nil
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if !ran.Load() {
			t.Fatalf("%s: the shared phase hook did not run", step.name)
		}
		if !finished.Load() {
			t.Fatalf("%s: a read of another table waited for the row rewrite", step.name)
		}
		if readErr != nil {
			t.Fatal(readErr)
		}
		// The rows were under their new keys when the read ran: the
		// rewrite is what the shared phase must cover.
		if final := bigRowKeys(t, c); hookKeys != final {
			t.Fatalf("%s: row keys %s in the shared phase, %s after it", step.name, hookKeys, final)
		}
		checkBigTable(t, c, "big", step.name)
	}
}

// bigRowKeys lists the keys of big's row tree.
func bigRowKeys(t *testing.T, c *Catalog) string {
	t.Helper()
	iter, err := c.tableTrees["big"].Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	var keys []string
	for iter.HasNext() {
		k, _, err := iter.Next()
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, fmt.Sprintf("%q", k))
	}
	return fmt.Sprint(keys)
}

// TestPrimaryKeyDDLRedoesAfterConcurrentSchemaChange pins that a schema
// change between the shared rewrite and the publication puts the rows and
// the indexes back and runs the statement again under the exclusive lock.
func TestPrimaryKeyDDLRedoesAfterConcurrentSchemaChange(t *testing.T) {
	c := newColumnDDLCatalog(t)
	t.Cleanup(func() { columnDDLPublishHook = nil })
	for i, step := range primaryKeySteps {
		hooked := 0
		columnDDLPublishHook = func() {
			hooked++
			mustExec(t, c, fmt.Sprintf("CREATE TABLE side%d (id INTEGER PRIMARY KEY)", i))
		}
		before := columnDDLRedos.Load()
		err := step.run(c)
		columnDDLPublishHook = nil
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if hooked != 1 || columnDDLRedos.Load() != before+1 {
			t.Fatalf("%s: publish hook ran %d times, %d redos; want 1 and 1", step.name, hooked, columnDDLRedos.Load()-before)
		}
		checkBigTable(t, c, "big", step.name)
	}
}

// TestPrimaryKeyDDLOfTableRenamedMeanwhile pins that a table renamed
// between the shared rewrite and the publication fails the statement with
// its rows back under their old keys and its indexes pointing at them
// again: the redo finds no table of the old name, so nothing else would
// repair the indexes rebuilt for the new keys.
func TestPrimaryKeyDDLOfTableRenamedMeanwhile(t *testing.T) {
	for _, step := range primaryKeySteps {
		c := newColumnDDLCatalog(t)
		if step.name == primaryKeySteps[1].name { // ADD needs a table without a key
			if err := primaryKeySteps[0].run(c); err != nil {
				t.Fatal(err)
			}
		}
		var renameErr error
		columnDDLPublishHook = func() {
			parsed, err := query.Parse("ALTER TABLE big RENAME TO big2")
			if err == nil {
				// The body: AlterTableRename itself waits for the DDL.
				err = c.alterTableRename(parsed.(*query.AlterTableStmt))
			}
			renameErr = err
		}
		err := step.run(c)
		columnDDLPublishHook = nil
		if renameErr != nil {
			t.Fatal(renameErr)
		}
		if err == nil {
			t.Fatalf("%s of a table renamed meanwhile succeeded", step.name)
		}
		checkBigTable(t, c, "big2", step.name+" of a renamed table")
	}
}

// TestPrimaryKeyDDLRedoThenRollback pins that a redone primary key change
// is still undone by a rollback.
func TestPrimaryKeyDDLRedoThenRollback(t *testing.T) {
	c := newColumnDDLCatalog(t)
	columnDDLPublishHook = func() { c.invalidateSchemaCache() }
	t.Cleanup(func() { columnDDLPublishHook = nil })
	c.BeginTransaction(1)
	for _, step := range primaryKeySteps {
		if err := step.run(c); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	checkBigTable(t, c, "big", "ROLLBACK")
	if pk := c.tables["big"].PrimaryKey; fmt.Sprint(pk) != "[id]" {
		t.Fatalf("primary key after ROLLBACK = %v", pk)
	}
}

// TestPrimaryKeyDDLRebuildsStaleIndexExclusively pins the fallback: an
// index whose rebuild changes its definition (an older composite index
// gaining NULL entries) is rebuilt after the publication, under the
// exclusive lock, and gets the change.
func TestPrimaryKeyDDLRebuildsStaleIndexExclusively(t *testing.T) {
	c := newColumnDDLCatalog(t)
	mustExec(t, c, "CREATE INDEX iab ON big (a, b)")
	c.indexes["iab"].NullEntries = false
	if err := primaryKeySteps[0].run(c); err != nil {
		t.Fatal(err)
	}
	if !c.indexes["iab"].NullEntries {
		t.Fatal("the stale composite index was not rebuilt with NULL entries")
	}
	checkBigTable(t, c, "big", primaryKeySteps[0].name)
}
