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
