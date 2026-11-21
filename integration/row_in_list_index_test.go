package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestRowInListCompositeIndex pins (a, b) IN ((1, 2), ...) over a
// composite index: each pair is read through the index's prefix (it read
// the whole table: 4.7 s for 500 pairs over 20,000 rows). The rows must
// be the ones a scan finds, with NULLs, repeated pairs, NOT IN, UPDATE and
// a transaction's own uncommitted rows.
func TestRowInListCompositeIndex(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ord (id INT PRIMARY KEY, shop INT, no INT, total INT, UNIQUE KEY u_sn (shop, no))")
	for i := 0; i < 300; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO ord VALUES (%d, %d, %d, 0)", i, i%10, i))
	}
	mustExec(t, db, ctx, "INSERT INTO ord VALUES (1000, NULL, 5, 0), (1001, 5, NULL, 0)")
	var pairs []string
	for i := 0; i < 60; i++ {
		pairs = append(pairs, fmt.Sprintf("(%d, %d)", (i*7)%10, (i*7)%300))
	}
	pairs = append(pairs, "(5, NULL)", "(NULL, 5)", "(3, 3)", "(3, 3)", "(4, 999)")
	list := strings.Join(pairs, ", ")
	for _, c := range []struct{ indexed, scan string }{
		{"SELECT id FROM ord WHERE (shop, no) IN (" + list + ") ORDER BY id", "SELECT id FROM ord WHERE (shop + 0, no + 0) IN (" + list + ") ORDER BY id"},
		{"SELECT id FROM ord WHERE (shop, no) IN (" + list + ") AND total = 0 ORDER BY id", "SELECT id FROM ord WHERE (shop + 0, no + 0) IN (" + list + ") AND total = 0 ORDER BY id"},
		{"SELECT COUNT(*) FROM ord WHERE (shop, no) NOT IN (" + list + ")", "SELECT COUNT(*) FROM ord WHERE (shop + 0, no + 0) NOT IN (" + list + ")"},
	} {
		got, want := rowsToStr(t, db, ctx, c.indexed), rowsToStr(t, db, ctx, c.scan)
		if got != want || want == "" {
			t.Errorf("%.90s\n got  %.120s\n want %.120s", c.indexed, got, want)
		}
	}
	mustExec(t, db, ctx, "UPDATE ord SET total = total + 1 WHERE (shop, no) IN ("+list+")")
	if got, want := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM ord WHERE total = 1"), rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM ord WHERE (shop + 0, no + 0) IN ("+list+")"); got != want {
		t.Errorf("UPDATE changed %s rows, want %s", got, want)
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(ctx, "INSERT INTO ord VALUES (2000, 4, 999, 7)"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "SELECT id FROM ord WHERE (shop, no) IN ((4, 999), (3, 3)) ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		_ = rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	if fmt.Sprint(ids) != "[3 2000]" {
		t.Errorf("in a transaction: %v, want [3 2000]", ids)
	}
}
