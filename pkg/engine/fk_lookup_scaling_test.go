package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// fkScalingTimes builds a parent table of parents rows and a child table
// of children rows (with an index on the foreign key when indexed), then
// times 200 child INSERTs and 20 parent DELETEs that cascade.
func fkScalingTimes(t *testing.T, parents, children int, indexed bool) (insert, del time.Duration) {
	t.Helper()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	exec := func(s string, args ...interface{}) {
		t.Helper()
		if _, err := db.Exec(ctx, s, args...); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	exec("CREATE TABLE p (id INTEGER PRIMARY KEY)")
	const child = "CREATE TABLE c (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON DELETE CASCADE)"
	if indexed {
		exec(child)
		exec("CREATE INDEX c_pid ON c (pid)") // replaces the key's implicit index
	} else {
		// The catalog installs the constraint without the SQL engine's
		// automatic index. Keep the FK in place for the scan comparison.
		if _, err := db.catalog.ExecuteQuery(child); err != nil {
			t.Fatal(err)
		}
	}
	if len(db.catalog.ForeignKeyNames("c")) != 1 || (len(db.catalog.ForeignKeysWithoutIndex("c")) == 0) != indexed {
		t.Fatalf("unexpected child key setup (indexed=%v)", indexed)
	}
	bulk := func(table string, n int, row func(i int) string) {
		for i := 0; i < n; i += 1000 {
			var sb strings.Builder
			sb.WriteString("INSERT INTO " + table + " VALUES ")
			for j := i; j < i+1000 && j < n; j++ {
				if j > i {
					sb.WriteString(",")
				}
				sb.WriteString(row(j))
			}
			exec(sb.String())
		}
	}
	bulk("p", parents, func(i int) string { return fmt.Sprintf("(%d)", i) })
	bulk("c", children, func(i int) string { return fmt.Sprintf("(%d,%d)", i, i%parents) })

	start := time.Now()
	for i := 0; i < 200; i++ {
		exec("INSERT INTO c VALUES (?, ?)", children+i, (i*7)%parents)
	}
	insert = time.Since(start)
	start = time.Now()
	for i := 0; i < 20; i++ {
		exec("DELETE FROM p WHERE id = ?", parents-1-i)
	}
	return insert, time.Since(start)
}

// A child INSERT scanned the whole parent table to check its parent, and a
// parent DELETE scanned the whole child table for children even with an
// index on the foreign key. The parent is now found by primary key: 40x
// more rows must not make the INSERT anywhere near 40x slower. The children
// are found through the index: on a large child table the indexed DELETE
// must clearly beat the scan. (Index range lookups still walk the index's
// keys, see btree.Scan, so they are not size-independent.)
func TestForeignKeyLookupsDoNotScanTables(t *testing.T) {
	if testing.Short() {
		t.Skip("builds 80,000-row tables")
	}
	smallIns, _ := fkScalingTimes(t, 1000, 2000, true)
	bigIns, indexedDel := fkScalingTimes(t, 40000, 80000, true)
	_, scanDel := fkScalingTimes(t, 40000, 80000, false)
	t.Logf("insert %v -> %v; delete indexed %v, scanned %v", smallIns, bigIns, indexedDel, scanDel)
	if bigIns > 8*smallIns+50*time.Millisecond {
		t.Errorf("child INSERT: %v with a 40x larger parent table vs %v; the parent lookup scans the table", bigIns, smallIns)
	}
	if indexedDel*4 > scanDel {
		t.Errorf("parent DELETE with an index on the foreign key took %v, without %v; the index is not used", indexedDel, scanDel)
	}
}
