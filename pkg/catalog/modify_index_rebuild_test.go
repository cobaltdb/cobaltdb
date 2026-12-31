package catalog

import (
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A MODIFY that rewrites rows rebuilds the table's indexes under the
// shared catalog lock before the definition is published
// (rebuildIndexesSharedLocked): it rebuilt them under the exclusive lock,
// so every statement of every table waited for it (2.4-3.5 s for 200,000
// rows with three indexes). An index whose rebuild changes its definition
// (here a fold change: column a becomes text of the table's
// case-insensitive collation and back) gets the entries of its new
// definition, which it takes at publication.

var modifyIndexSteps = []string{
	"ALTER TABLE big MODIFY COLUMN a VARCHAR(10)",
	"ALTER TABLE big MODIFY COLUMN a INTEGER",
}

func newModifyIndexCatalog(t *testing.T) *Catalog {
	t.Helper()
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, b VARCHAR(10)) COLLATE utf8mb4_0900_ai_ci")
	mustExec(t, c, "CREATE INDEX ia ON big (a)")
	mustExec(t, c, "CREATE INDEX iba ON big (b, a)")
	mustExec(t, c, "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "INSERT INTO other VALUES (1, 10)")
	mustExec(t, c, "INSERT INTO big VALUES (1, 10, 'x'), (2, 20, 'Y')")
	return c
}

// checkModifiedTable checks table's rows, lookups through its indexes,
// CHECK TABLE and that every index's fold flag fits its columns.
func checkModifiedTable(t *testing.T, c *Catalog, table, after string) {
	t.Helper()
	for q, want := range map[string]string{
		"SELECT * FROM " + table + " ORDER BY id":               "[[1 10 x] [2 20 Y]]",
		"SELECT id FROM " + table + " WHERE a = 20":             "[[2]]",
		"SELECT id FROM " + table + " WHERE b = 'y'":            "[[2]]",
		"SELECT id FROM " + table + " WHERE b = 'X' AND a = 10": "[[1]]",
	} {
		if got := fmt.Sprint(mustExec(t, c, q).Rows); got != want {
			t.Fatalf("after %s: %s = %s, want %s", after, q, got, want)
		}
	}
	msgs, err := c.CheckTable(table)
	if err != nil || len(msgs) != 0 {
		t.Fatalf("after %s: CHECK TABLE %s = %v, %v", after, table, msgs, err)
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	for name, idx := range c.indexes {
		if idx.TableName == table && idx.Folded != indexFolds(c.tables[table], idx.Columns) {
			t.Fatalf("after %s: index %s Folded = %v", after, name, idx.Folded)
		}
	}
}

func TestModifyRebuildsIndexesUnderSharedLock(t *testing.T) {
	c := newModifyIndexCatalog(t)
	t.Cleanup(func() { replaceTreeHook = nil })
	for _, step := range modifyIndexSteps {
		ran := false
		var report error
		replaceTreeHook = func() {
			if ran {
				return
			}
			ran = true
			if ok, err := readWithin(t, c, 5*time.Second); !ok || err != nil {
				report = fmt.Errorf("a read of another table during the index rebuild: finished %v, %v", ok, err)
			}
		}
		err := runColumnDDLStep(c, step)
		replaceTreeHook = nil
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if !ran {
			t.Fatalf("%s: no index was rebuilt", step)
		}
		if report != nil {
			t.Fatalf("%s: %v", step, report)
		}
		checkModifiedTable(t, c, "big", step)
	}
}

// TestModifyIndexRebuildRedo pins that a schema change between the shared
// rebuild and the publication puts the rows and the indexes back, and the
// statement runs again under the exclusive lock.
func TestModifyIndexRebuildRedo(t *testing.T) {
	c := newModifyIndexCatalog(t)
	t.Cleanup(func() { columnDDLPublishHook = nil })
	for i, step := range modifyIndexSteps {
		hooked := 0
		columnDDLPublishHook = func() {
			hooked++
			mustExec(t, c, fmt.Sprintf("CREATE TABLE side%d (id INTEGER PRIMARY KEY)", i))
		}
		before := columnDDLRedos.Load()
		err := runColumnDDLStep(c, step)
		columnDDLPublishHook = nil
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if hooked != 1 || columnDDLRedos.Load() != before+1 {
			t.Fatalf("%s: publish hook ran %d times, %d redos; want 1 and 1", step, hooked, columnDDLRedos.Load()-before)
		}
		checkModifiedTable(t, c, "big", step+" (redone)")
	}
}

// TestModifyOfTableRenamedMeanwhile pins that the indexes rebuilt for the
// new values are put back when the statement fails: the redo finds no
// table of the old name, so nothing else would repair them.
func TestModifyOfTableRenamedMeanwhile(t *testing.T) {
	c := newModifyIndexCatalog(t)
	var renameErr error
	columnDDLPublishHook = func() {
		parsed, err := query.Parse("ALTER TABLE big RENAME TO big2")
		if err == nil {
			err = c.alterTableRename(parsed.(*query.AlterTableStmt))
		}
		renameErr = err
	}
	err := runColumnDDLStep(c, modifyIndexSteps[0])
	columnDDLPublishHook = nil
	if renameErr != nil {
		t.Fatal(renameErr)
	}
	if err == nil {
		t.Fatal("MODIFY of a table renamed meanwhile succeeded")
	}
	checkModifiedTable(t, c, "big2", "MODIFY of a renamed table")
	if typ := c.tables["big2"].Columns[1].Type; typ != "INTEGER" {
		t.Fatalf("column a of big2 is %s", typ)
	}
}

// TestModifyIndexRebuildRollback pins that a rollback gives the indexes
// their old definitions and entries back.
func TestModifyIndexRebuildRollback(t *testing.T) {
	c := newModifyIndexCatalog(t)
	c.BeginTransaction(1)
	if err := runColumnDDLStep(c, modifyIndexSteps[0]); err != nil {
		t.Fatal(err)
	}
	if !c.indexes["ia"].Folded {
		t.Fatal("index ia of a text column of a case-insensitive collation is not folded")
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	checkModifiedTable(t, c, "big", "ROLLBACK")
}
