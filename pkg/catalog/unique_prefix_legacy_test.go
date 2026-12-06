package catalog_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A database written before unique key prefixes were enforced holds its
// unique prefix indexes with whole-value keys and no
// IndexDef.PrefixLengths (built here with LegacyPrefixKeysForTest, the
// exact definition and keys such a version stored). It must open with its
// rows, keep enforcing whole values with usable indexes, through a crash
// too, and move to prefix keys only through REINDEX, which first checks
// for rows sharing a prefix and changes nothing when it finds some or
// fails part way.

func legacyOpts() *engine.Options {
	return &engine.Options{CoreStorage: engine.CoreStorage{SyncMode: engine.SyncFull}}
}

func legacyRows(t *testing.T, db *engine.DB, q string) string {
	t.Helper()
	rows, err := db.Query(context.Background(), q)
	if err != nil {
		return "ERR " + err.Error()
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		v := make([]interface{}, len(rows.Columns()))
		p := make([]interface{}, len(v))
		for i := range v {
			p[i] = &v[i]
		}
		if err := rows.Scan(p...); err != nil {
			t.Fatal(err)
		}
		cells := make([]string, len(v))
		for i, x := range v {
			cells[i] = fmt.Sprint(x)
		}
		out = append(out, strings.Join(cells, "|"))
	}
	return strings.Join(out, ";")
}

func legacyExec(t *testing.T, db *engine.DB, q string) {
	t.Helper()
	if _, err := db.Exec(context.Background(), q); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

func legacyDup(t *testing.T, db *engine.DB, q, want string) {
	t.Helper()
	_, err := db.Exec(context.Background(), q)
	var dup *catalog.DuplicateKeyError
	if !errors.As(err, &dup) || dup.MySQLMessage() != want {
		t.Fatalf("%s: %v, want %s", q, err, want)
	}
}

// prefixLengths returns the stored PrefixLengths of table lg's unique index.
func prefixLengths(t *testing.T, db *engine.DB) []int {
	t.Helper()
	for _, idx := range db.GetCatalog().GetTableIndexes("lg") {
		if idx.Unique {
			return idx.PrefixLengths
		}
	}
	t.Fatal("lg has no unique index")
	return nil
}

func uniqueIndexName(t *testing.T, db *engine.DB) string {
	t.Helper()
	for _, idx := range db.GetCatalog().GetTableIndexes("lg") {
		if idx.Unique {
			return idx.Name
		}
	}
	t.Fatal("lg has no unique index")
	return ""
}

// checkUsable asserts the table's index matches its rows and that lookups
// on the indexed column find full values.
func checkUsable(t *testing.T, db *engine.DB, wantRows string) {
	t.Helper()
	if got := legacyRows(t, db, "SELECT id, s FROM lg ORDER BY id"); got != wantRows {
		t.Fatalf("rows %q, want %q", got, wantRows)
	}
	if got := legacyRows(t, db, "CHECK TABLE lg"); !strings.HasSuffix(got, "|OK") {
		t.Fatalf("CHECK TABLE lg: %s", got)
	}
	for _, r := range strings.Split(wantRows, ";") {
		parts := strings.SplitN(r, "|", 2)
		if got := legacyRows(t, db, "SELECT id FROM lg WHERE s = '"+parts[1]+"'"); got != parts[0] {
			t.Fatalf("lookup of %s: %q, want %s", parts[1], got, parts[0])
		}
	}
}

func crashCopy(t *testing.T, path string) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "crash")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(dir, filepath.Base(path))
	for _, suffix := range []string{"", ".wal", "-journal", ".salt"} {
		b, err := os.ReadFile(path + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst+suffix, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func TestLegacyUniquePrefixIndexReopensAndAdopts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	legacyExec(t, db, "CREATE TABLE lg (id INT PRIMARY KEY, s VARCHAR(20), UNIQUE KEY u (s(3)))")
	legacyExec(t, db, "INSERT INTO lg VALUES (1, 'abc-one')")
	if got := prefixLengths(t, db); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("new index PrefixLengths %v, want [3]", got)
	}
	if err := catalog.LegacyPrefixKeysForTest(db.GetCatalog(), uniqueIndexName(t, db)); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// The legacy file reopens with its rows, keeps whole-value semantics
	// (the prefix collision it allowed stays allowed) and usable lookups.
	db, err = engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	if got := prefixLengths(t, db); got != nil {
		t.Fatalf("legacy index reopened with PrefixLengths %v", got)
	}
	if got := db.GetCatalog().LegacyUniquePrefixIndexes(); !reflect.DeepEqual(got, []string{"lg.u"}) {
		t.Fatalf("LegacyUniquePrefixIndexes %v", got)
	}
	legacyExec(t, db, "INSERT INTO lg VALUES (2, 'abc-two')")
	legacyDup(t, db, "INSERT INTO lg VALUES (9, 'abc-one')", "Duplicate entry 'abc-one' for key 'lg.u'")
	checkUsable(t, db, "1|abc-one;2|abc-two")

	// A crash: WAL replay rebuilds the legacy index with whole-value keys.
	if err := db.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	legacyExec(t, db, "INSERT INTO lg VALUES (3, 'abc-three')")
	cdb, err := engine.Open(crashCopy(t, path), legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	if got := prefixLengths(t, cdb); got != nil {
		t.Fatalf("legacy index after a crash: PrefixLengths %v", got)
	}
	checkUsable(t, cdb, "1|abc-one;2|abc-two;3|abc-three")
	_ = cdb.Close()

	// REINDEX finds the rows sharing the prefix and changes nothing.
	_, err = db.Exec(context.Background(), "REINDEX lg")
	var coll *catalog.PrefixKeyCollisionError
	if !errors.As(err, &coll) || coll.Table != "lg" || coll.Index != "u" || coll.Value != "abc" ||
		!reflect.DeepEqual(coll.RowKeys, []string{"(id=1)", "(id=2)", "(id=3)"}[:len(coll.RowKeys)]) || len(coll.RowKeys) < 2 {
		t.Fatalf("REINDEX over a shared prefix: %v (%+v)", err, coll)
	}
	if !strings.Contains(err.Error(), "lg.u") || !strings.Contains(err.Error(), "'abc'") || !strings.Contains(err.Error(), "no index was changed") {
		t.Fatalf("collision error not actionable: %v", err)
	}
	if got := prefixLengths(t, db); got != nil {
		t.Fatalf("failed REINDEX left PrefixLengths %v", got)
	}
	checkUsable(t, db, "1|abc-one;2|abc-two;3|abc-three")
	legacyExec(t, db, "INSERT INTO lg VALUES (4, 'abc-four')") // still whole values
	legacyExec(t, db, "DELETE FROM lg WHERE id IN (2, 3, 4)")

	// An adoption failing part way puts the whole-value index back.
	restore := catalog.SetAdoptPrefixKeysHookForTest(func(string) error { return errors.New("injected failure") })
	_, err = db.Exec(context.Background(), "REINDEX lg")
	restore()
	if err == nil || !strings.Contains(err.Error(), "injected failure") {
		t.Fatalf("REINDEX with an injected failure: %v", err)
	}
	if got := prefixLengths(t, db); got != nil {
		t.Fatalf("failed adoption left PrefixLengths %v", got)
	}
	legacyExec(t, db, "INSERT INTO lg VALUES (5, 'abc-five')")
	checkUsable(t, db, "1|abc-one;5|abc-five")
	legacyExec(t, db, "DELETE FROM lg WHERE id = 5")

	// A transaction's uncommitted writes hold whole-value keys: REINDEX
	// waits for them to end rather than mixing generations.
	tx, err := db.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(context.Background(), "INSERT INTO lg VALUES (6, 'xyz')"); err != nil {
		t.Fatal(err)
	}
	done := make(chan error)
	go func() {
		_, err := db.Exec(context.Background(), "REINDEX lg")
		done <- err
	}()
	if err := <-done; err == nil || !strings.Contains(err.Error(), "uncommitted writes") {
		t.Fatalf("REINDEX during a transaction's writes: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := prefixLengths(t, db); got != nil {
		t.Fatalf("refused REINDEX left PrefixLengths %v", got)
	}

	// Without collisions REINDEX moves the index to prefix keys.
	legacyExec(t, db, "REINDEX lg")
	if got := prefixLengths(t, db); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("adopted index PrefixLengths %v, want [3]", got)
	}
	if got := db.GetCatalog().LegacyUniquePrefixIndexes(); len(got) != 0 {
		t.Fatalf("LegacyUniquePrefixIndexes after REINDEX: %v", got)
	}
	legacyDup(t, db, "INSERT INTO lg VALUES (7, 'abc-seven')", "Duplicate entry 'abc' for key 'lg.u'")
	checkUsable(t, db, "1|abc-one;6|xyz")

	// The adoption survives a crash and a clean reopen.
	legacyExec(t, db, "INSERT INTO lg VALUES (8, 'mno')")
	cdb, err = engine.Open(crashCopy(t, path), legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	if got := prefixLengths(t, cdb); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("after a crash: PrefixLengths %v", got)
	}
	legacyDup(t, cdb, "INSERT INTO lg VALUES (9, 'mno-2')", "Duplicate entry 'mno' for key 'lg.u'")
	checkUsable(t, cdb, "1|abc-one;6|xyz;8|mno")
	_ = cdb.Close()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if got := prefixLengths(t, db); !reflect.DeepEqual(got, []int{3}) {
		t.Fatalf("after reopen: PrefixLengths %v", got)
	}
	legacyDup(t, db, "INSERT INTO lg VALUES (9, 'xyz-2')", "Duplicate entry 'xyz' for key 'lg.u'")
	checkUsable(t, db, "1|abc-one;6|xyz;8|mno")
}
