package catalog

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"github.com/cobaltdb/cobaltdb/pkg/storage"
)

// readWithin runs a point read of other on another goroutine and reports
// whether it finished within d.
func readWithin(t *testing.T, c *Catalog, d time.Duration) (bool, error) {
	t.Helper()
	stmt, err := query.Parse("SELECT v FROM other WHERE id = 1")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, _, err := c.Select(stmt.(*query.SelectStmt), nil)
		done <- err
	}()
	select {
	case err := <-done:
		return true, err
	case <-time.After(d):
		return false, nil
	}
}

// TestCreateIndexDoesNotBlockReads pins that CREATE INDEX builds its tree
// under the shared catalog lock: it held the exclusive one for the whole
// build, so a point read of any other table waited for it (half a second
// for 200,000 rows, minutes for a large table).
func TestCreateIndexDoesNotBlockReads(t *testing.T) {
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER)")
	mustExec(t, c, "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "INSERT INTO other VALUES (1, 10)")
	for i := 0; i < 300; i += 100 {
		q := "INSERT INTO big VALUES "
		for j := i; j < i+100; j++ {
			if j > i {
				q += ","
			}
			q += fmt.Sprintf("(%d, %d)", j, j%7)
		}
		mustExec(t, c, q)
	}

	var ran, finished atomic.Bool
	var readErr error
	indexBuildHook = func(index string) {
		if index != "ia" {
			return
		}
		ran.Store(true)
		ok, err := readWithin(t, c, 5*time.Second)
		finished.Store(ok)
		readErr = err
	}
	t.Cleanup(func() { indexBuildHook = nil })

	mustExec(t, c, "CREATE INDEX ia ON big (a)")
	if !ran.Load() {
		t.Fatal("the build hook did not run")
	}
	if !finished.Load() {
		t.Fatal("a read of another table waited for CREATE INDEX's build")
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
	res := mustExec(t, c, "SELECT COUNT(*) FROM big WHERE a = 3")
	if len(res.Rows) != 1 || fmt.Sprint(res.Rows[0][0]) != "43" {
		t.Fatalf("COUNT through the new index = %v, want 43", res.Rows)
	}
	if c.indexes["ia"] == nil || c.indexes["ia"].Status != IndexActive {
		t.Fatal("index ia is not published")
	}
}

// TestCreateIndexRebuildsAfterConcurrentDDL pins the publication check: a
// DDL that ran between the shared-lock build and the exclusive publication
// (here one changing the table's rows' tree) makes the index build again,
// so it never indexes a tree the table no longer reads.
func TestCreateIndexRebuildsAfterConcurrentDDL(t *testing.T) {
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER)")
	mustExec(t, c, "INSERT INTO big VALUES (1, 1), (2, 2)")
	builds := 0
	indexBuildHook = func(index string) {
		if index != "ia" {
			return
		}
		builds++
		if builds == 1 {
			// Another DDL moves the schema on before publication.
			c.invalidateSchemaCache()
		}
	}
	t.Cleanup(func() { indexBuildHook = nil })
	mustExec(t, c, "CREATE INDEX ia ON big (a)")
	if builds != 2 {
		t.Fatalf("index built %d times, want 2 (once more under the exclusive lock)", builds)
	}
	res := mustExec(t, c, "SELECT id FROM big WHERE a = 2")
	if len(res.Rows) != 1 || fmt.Sprint(res.Rows[0][0]) != "2" {
		t.Fatalf("lookup through the rebuilt index = %v", res.Rows)
	}
}

// blockingBackend holds every page write once armed until released.
type blockingBackend struct {
	storage.Backend
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingBackend) WriteAt(buf []byte, off int64) (int, error) {
	if b.armed.Load() {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return b.Backend.WriteAt(buf, off)
}

// TestSaveDoesNotBlockReads pins that Catalog.Save, which every DDL runs
// to persist the schema, writes pages without the exclusive catalog lock
// or the buffer pool's lock: both were held for the whole flush, so every
// read of the server waited for the disk after each DDL.
func TestSaveDoesNotBlockReads(t *testing.T) {
	backend := &blockingBackend{Backend: storage.NewMemory(), entered: make(chan struct{}), release: make(chan struct{})}
	pool := storage.NewBufferPool(1024, backend)
	tree, err := btree.NewBTree(pool)
	if err != nil {
		t.Fatal(err)
	}
	c := New(tree, pool, nil)
	mustExec(t, c, "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "INSERT INTO other VALUES (1, 10)")
	if ok, err := readWithin(t, c, 5*time.Second); !ok || err != nil {
		t.Fatalf("warm-up read: finished=%v err=%v", ok, err)
	}

	backend.armed.Store(true)
	saved := make(chan error, 1)
	go func() { saved <- c.Save() }()
	select {
	case <-backend.entered:
	case err := <-saved:
		t.Fatalf("Save wrote no page (err %v)", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Save did not reach a page write")
	}
	ok, readErr := readWithin(t, c, 5*time.Second)
	backend.armed.Store(false)
	close(backend.release)
	if err := <-saved; err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatal("a read waited for Save's page writes")
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
}

// TestCheckTableDoesNotBlockReads pins that CHECK TABLE holds the catalog
// lock shared: it held it exclusively, so every read waited for the check.
func TestCheckTableDoesNotBlockReads(t *testing.T) {
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER)")
	mustExec(t, c, "CREATE INDEX ia ON big (a)")
	mustExec(t, c, "INSERT INTO big VALUES (1, 1), (2, 2)")
	mustExec(t, c, "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "INSERT INTO other VALUES (1, 10)")
	var finished atomic.Bool
	var readErr error
	checkTableHook = func() {
		ok, err := readWithin(t, c, 5*time.Second)
		finished.Store(ok)
		readErr = err
	}
	t.Cleanup(func() { checkTableHook = nil })
	problems, err := c.CheckTable("big")
	if err != nil || len(problems) != 0 {
		t.Fatalf("CheckTable: problems %v, err %v", problems, err)
	}
	if !finished.Load() {
		t.Fatal("a read of another table waited for CHECK TABLE")
	}
	if readErr != nil {
		t.Fatal(readErr)
	}
}

// TestFailedIndexBuildReleasesLocks pins the failure path of the shared-lock
// build: a UNIQUE index over duplicate values fails, frees its tree and
// leaves the catalog usable (a nil build was discarded, and the panic
// left the shared lock held, so the next DDL waited forever).
func TestFailedIndexBuildReleasesLocks(t *testing.T) {
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE d (id INTEGER PRIMARY KEY, a INTEGER)")
	mustExec(t, c, "INSERT INTO d VALUES (1, 5), (2, 5)")
	if _, err := c.ExecuteQuery("CREATE UNIQUE INDEX ua ON d (a)"); err == nil {
		t.Fatal("UNIQUE index over duplicates succeeded")
	}
	if c.indexes["ua"] != nil {
		t.Fatal("failed index was published")
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		mustExec(t, c, "CREATE INDEX ia ON d (a)")
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("a DDL after the failed build waited for a lock")
	}
	res := mustExec(t, c, "SELECT id FROM d WHERE a = 5 ORDER BY id")
	if len(res.Rows) != 2 {
		t.Fatalf("rows through ia = %v", res.Rows)
	}
}

// columnDDLStep is one column DDL and the rows of big after it.
type columnDDLStep struct {
	sql  string
	want string
}

var columnDDLSteps = []columnDDLStep{
	{"ALTER TABLE big ADD COLUMN d INT DEFAULT 5", "[[1 10 x 5] [2 20 y 5]]"},
	{"ALTER TABLE big MODIFY COLUMN a BIGINT", "[[1 10 x 5] [2 20 y 5]]"},
	{"ALTER TABLE big MODIFY COLUMN d INT FIRST", "[[5 1 10 x] [5 2 20 y]]"},
	{"ALTER TABLE big DROP COLUMN b", "[[5 1 10] [5 2 20]]"},
}

// runColumnDDLStep runs one column DDL statement through the catalog
// call the engine makes for it.
func runColumnDDLStep(c *Catalog, sql string) error {
	parsed, err := query.Parse(sql)
	if err != nil {
		return err
	}
	stmt := parsed.(*query.AlterTableStmt)
	switch {
	case stmt.Action == "ADD":
		return c.AlterTableAddColumn(stmt)
	case stmt.Action == "DROP":
		return c.AlterTableDropColumn(stmt)
	case stmt.First || stmt.After != "":
		return c.MoveColumn(stmt.Table, stmt.Column.Name, stmt.First, stmt.After)
	default:
		return c.AlterTableModifyColumn(stmt)
	}
}

func newColumnDDLCatalog(t *testing.T) *Catalog {
	t.Helper()
	c := newTestCatalog(t)
	mustExec(t, c, "CREATE TABLE big (id INTEGER PRIMARY KEY, a INTEGER, b VARCHAR(10))")
	mustExec(t, c, "CREATE INDEX ia ON big (a)")
	mustExec(t, c, "CREATE TABLE other (id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, c, "INSERT INTO other VALUES (1, 10)")
	mustExec(t, c, "INSERT INTO big VALUES (1, 10, 'x'), (2, 20, 'y')")
	return c
}

func checkBigRows(t *testing.T, c *Catalog, step columnDDLStep) {
	t.Helper()
	res := mustExec(t, c, "SELECT * FROM big ORDER BY id")
	if got := fmt.Sprint(res.Rows); got != step.want {
		t.Fatalf("after %s: rows %s, want %s", step.sql, got, step.want)
	}
	msgs, err := c.CheckTable("big")
	if err != nil || len(msgs) != 0 {
		t.Fatalf("after %s: CHECK TABLE = %v, %v", step.sql, msgs, err)
	}
}

// TestColumnDDLDoesNotBlockReads pins that ADD/DROP/MODIFY COLUMN and
// FIRST/AFTER rewrite their rows under the shared catalog lock: they held
// the exclusive one for the whole rewrite, so a point read of any other
// table waited for it (about a second for 200,000 rows).
func TestColumnDDLDoesNotBlockReads(t *testing.T) {
	c := newColumnDDLCatalog(t)
	for _, step := range columnDDLSteps {
		var ran, finished atomic.Bool
		var readErr error
		columnDDLSharedHook = func() {
			ran.Store(true)
			ok, err := readWithin(t, c, 5*time.Second)
			finished.Store(ok)
			readErr = err
		}
		err := runColumnDDLStep(c, step.sql)
		columnDDLSharedHook = nil
		if err != nil {
			t.Fatalf("%s: %v", step.sql, err)
		}
		if !ran.Load() {
			t.Fatalf("%s: the shared phase hook did not run", step.sql)
		}
		if !finished.Load() {
			t.Fatalf("%s: a read of another table waited for the row rewrite", step.sql)
		}
		if readErr != nil {
			t.Fatal(readErr)
		}
		checkBigRows(t, c, step)
	}
}

// TestColumnDDLRedoesAfterConcurrentSchemaChange pins the publication
// check: a schema change between the shared rewrite and the exclusive
// publication makes the statement put its rows back and run again under
// the exclusive lock, so each rewrite is applied once.
func TestColumnDDLRedoesAfterConcurrentSchemaChange(t *testing.T) {
	c := newColumnDDLCatalog(t)
	t.Cleanup(func() { columnDDLPublishHook = nil })
	for i, step := range columnDDLSteps {
		hooked := 0
		columnDDLPublishHook = func() {
			hooked++
			mustExec(t, c, fmt.Sprintf("CREATE TABLE side%d (id INTEGER PRIMARY KEY)", i))
		}
		before := columnDDLRedos.Load()
		err := runColumnDDLStep(c, step.sql)
		columnDDLPublishHook = nil
		if err != nil {
			t.Fatalf("%s: %v", step.sql, err)
		}
		if hooked != 1 || columnDDLRedos.Load() != before+1 {
			t.Fatalf("%s: publish hook ran %d times, %d redos; want 1 and 1", step.sql, hooked, columnDDLRedos.Load()-before)
		}
		checkBigRows(t, c, step)
	}
}

// TestColumnDDLOfTableDroppedMeanwhile pins that a table dropped between
// the shared rewrite and the publication fails the statement instead of
// publishing a column on a table that is gone.
func TestColumnDDLOfTableDroppedMeanwhile(t *testing.T) {
	c := newColumnDDLCatalog(t)
	columnDDLPublishHook = func() { mustExec(t, c, "DROP TABLE big") }
	t.Cleanup(func() { columnDDLPublishHook = nil })
	if err := runColumnDDLStep(c, columnDDLSteps[0].sql); err == nil {
		t.Fatal("ADD COLUMN of a table dropped meanwhile succeeded")
	}
	columnDDLPublishHook = nil
	res := mustExec(t, c, "SELECT v FROM other")
	if fmt.Sprint(res.Rows) != "[[10]]" {
		t.Fatalf("other = %v", res.Rows)
	}
}

// TestColumnDDLRedoThenRollback pins that the rows a redone column DDL
// rewrote are still undone by a rollback: the run whose rows were put
// back must not leave the undo entry of the run that is published without
// the values it rewrote (DROP COLUMN's dropped values).
func TestColumnDDLRedoThenRollback(t *testing.T) {
	c := newColumnDDLCatalog(t)
	columnDDLPublishHook = func() { c.invalidateSchemaCache() }
	t.Cleanup(func() { columnDDLPublishHook = nil })
	c.BeginTransaction(1)
	for _, step := range columnDDLSteps {
		if err := runColumnDDLStep(c, step.sql); err != nil {
			t.Fatalf("%s: %v", step.sql, err)
		}
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	checkBigRows(t, c, columnDDLStep{sql: "ROLLBACK", want: "[[1 10 x] [2 20 y]]"})
}
