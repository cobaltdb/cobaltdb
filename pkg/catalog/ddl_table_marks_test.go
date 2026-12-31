package catalog

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// A long DDL statement marks its table (catalog_ddl_marks.go) instead of
// holding forUpdateMu for its whole run: DML statements and commits that
// touch other tables go on, while those touching the table - directly,
// through a foreign key or through a trigger - wait for it.

// execAsync runs sql on its own goroutine; the channel gets its error.
func execAsync(c *Catalog, sql string) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := c.ExecuteQuery(sql)
		done <- err
	}()
	return done
}

// commitAsync runs sql in an explicit transaction on its own goroutine
// and commits it.
func commitAsync(c *Catalog, sql string) <-chan error {
	done := make(chan error, 1)
	go func() {
		c.BeginTransaction(77)
		if _, err := c.ExecuteQuery(sql); err != nil {
			_ = c.RollbackTransaction()
			done <- err
			return
		}
		done <- c.CommitTransaction()
	}()
	return done
}

func finished(ch <-chan error, d time.Duration) (bool, error) {
	select {
	case err := <-ch:
		return true, err
	case <-time.After(d):
		return false, nil
	}
}

func newMarksCatalog(t *testing.T) *Catalog {
	t.Helper()
	c := newColumnDDLCatalog(t)
	mustExec(t, c, "CREATE TABLE kid (id INTEGER PRIMARY KEY, big_id INTEGER REFERENCES big(id))")
	mustExec(t, c, "CREATE TABLE fired (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "CREATE TRIGGER fired_big AFTER INSERT ON fired FOR EACH ROW INSERT INTO big (id, a, b) VALUES (NEW.id, NEW.v, 't')")
	return c
}

// TestDDLLetsWritesToOtherTablesRun pins that DML statements and commits
// of tables a DDL does not touch run while it rewrites its table: they
// waited for the whole rewrite (2-4 s for 200,000 rows), as every write
// of the server did.
func TestDDLLetsWritesToOtherTablesRun(t *testing.T) {
	steps := append(append([]columnDDLStep(nil), columnDDLSteps...), columnDDLStep{sql: "CREATE INDEX ia2 ON big (a)"})
	for i, step := range steps {
		c := newMarksCatalog(t)
		for _, prev := range columnDDLSteps[:min(i, len(columnDDLSteps))] {
			if err := runColumnDDLStep(c, prev.sql); err != nil {
				t.Fatal(err)
			}
		}
		ran := false
		var report []string
		hook := func() {
			ran = true
			for _, w := range []struct {
				name string
				ch   <-chan error
			}{
				{"autocommit INSERT", execAsync(c, fmt.Sprintf("INSERT INTO other VALUES (%d, 1)", 100+i))},
				{"UPDATE", execAsync(c, "UPDATE other SET v = v + 1 WHERE id = 1")},
				{"transaction COMMIT", commitAsync(c, fmt.Sprintf("INSERT INTO other VALUES (%d, 2)", 200+i))},
			} {
				ok, err := finished(w.ch, 5*time.Second)
				if !ok || err != nil {
					report = append(report, fmt.Sprintf("%s of another table: finished %v, %v", w.name, ok, err))
				}
			}
		}
		columnDDLSharedHook = hook
		indexBuildHook = func(string) { hook() }
		err := runDDLStep(c, step.sql)
		columnDDLSharedHook, indexBuildHook = nil, nil
		if err != nil {
			t.Fatalf("%s: %v", step.sql, err)
		}
		if !ran {
			t.Fatalf("%s: the hook did not run", step.sql)
		}
		for _, r := range report {
			t.Errorf("%s: %s", step.sql, r)
		}
	}
}

// TestDDLHoldsWritesTouchingItsTable pins the other side: a write to the
// table, to a child table whose foreign key reads it, or to a table whose
// trigger writes it waits for the DDL and then runs on the new definition.
func TestDDLHoldsWritesTouchingItsTable(t *testing.T) {
	c := newMarksCatalog(t)
	var waiting []<-chan error
	var names []string
	columnDDLSharedHook = func() {
		for _, w := range []struct{ name, sql string }{
			{"the table", "INSERT INTO big (id, a, b) VALUES (3, 30, 'z')"},
			{"a child table", "INSERT INTO kid VALUES (1, 2)"},
			{"a table whose trigger writes it", "INSERT INTO fired VALUES (4, 40)"},
		} {
			ch := execAsync(c, w.sql)
			if ok, err := finished(ch, 200*time.Millisecond); ok {
				t.Errorf("a write to %s ran during the DDL (%v)", w.name, err)
				continue
			}
			waiting = append(waiting, ch)
			names = append(names, w.name)
		}
	}
	err := runColumnDDLStep(c, columnDDLSteps[0].sql)
	columnDDLSharedHook = nil
	if err != nil {
		t.Fatal(err)
	}
	for i, ch := range waiting {
		if ok, err := finished(ch, 5*time.Second); !ok || err != nil {
			t.Fatalf("the write to %s after the DDL: finished %v, %v", names[i], ok, err)
		}
	}
	res := mustExec(t, c, "SELECT * FROM big ORDER BY id")
	if got := fmt.Sprint(res.Rows); got != "[[1 10 x 5] [2 20 y 5] [3 30 z 5] [4 40 t 5]]" {
		t.Fatalf("big = %s", got)
	}
	if msgs, err := c.CheckTable("big"); err != nil || len(msgs) != 0 {
		t.Fatalf("CHECK TABLE = %v, %v", msgs, err)
	}
}

// runDDLStep runs a column DDL step or a CREATE INDEX.
func runDDLStep(c *Catalog, sql string) error {
	if len(sql) > 12 && sql[:12] == "CREATE INDEX" {
		_, err := c.ExecuteQuery(sql)
		return err
	}
	return runColumnDDLStep(c, sql)
}

// TestBufferedWriteToMarkedTableFails pins the backstop: a buffered write
// reaching a table a DDL marks without its statement having waited (here
// a nested statement, whose outer one is assumed to have checked) fails
// as a conflict instead of writing a row built for the old definition.
func TestBufferedWriteToMarkedTableFails(t *testing.T) {
	c, _ := createCatalogWithTxnManager(t) // buffered writes
	mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, b VARCHAR(10))")
	end := c.beginTableDDL("big")
	defer end(false)
	c.BeginTransaction(5)
	defer func() { _ = c.RollbackTransaction() }()
	parsed, err := query.Parse("INSERT INTO big VALUES (9, 90, 'n')")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(context.Background(), stmtLockKey{}, true)
	_, _, err = c.Insert(ctx, parsed.(*query.InsertStmt), nil)
	if !errors.Is(err, txn.ErrConflict) {
		t.Fatalf("buffered write to a marked table: %v, want a conflict", err)
	}
}

// TestMarkedRebuildsLetCommitsRun pins that the index rebuild of ADD/DROP
// PRIMARY KEY and the reads of CHECK TABLE take no commit lock: the table
// is marked, so commits of other tables go on. Both held every commit
// lock, and a commit of any table waited for them (0.9 s for 200,000 rows).
func TestMarkedRebuildsLetCommitsRun(t *testing.T) {
	steps := []struct {
		name string
		hook *func()
		run  func(c *Catalog) error
	}{
		{primaryKeySteps[0].name, &replaceTreeHook, primaryKeySteps[0].run},
		{primaryKeySteps[2].name, &replaceTreeHook, primaryKeySteps[2].run},
		{"CHECK TABLE", &checkTableHook, func(c *Catalog) error { _, err := c.CheckTable("big"); return err }},
	}
	for i, step := range steps {
		c, _ := createCatalogWithTxnManager(t) // commits take commit locks
		mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, b VARCHAR(10))")
		mustExec(t, c, "CREATE INDEX ia ON big (a)")
		mustExec(t, c, "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)")
		mustExec(t, c, "INSERT INTO big VALUES (1, 10, 'x'), (2, 20, 'y')")
		ran := false
		var report error
		*step.hook = func() {
			if ran {
				return
			}
			ran = true
			ok, err := finished(commitAsync(c, fmt.Sprintf("INSERT INTO other VALUES (%d, 1)", i)), 5*time.Second)
			if !ok || err != nil {
				report = fmt.Errorf("a commit of another table: finished %v, %v", ok, err)
			}
		}
		err := step.run(c)
		*step.hook = nil
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if !ran {
			t.Fatalf("%s: the hook did not run", step.name)
		}
		if report != nil {
			t.Errorf("%s: %v", step.name, report)
		}
	}
}
