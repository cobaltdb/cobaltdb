package integration

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCompositeJoinKeys pins joins whose ON condition has several column
// equalities (`l.shop = o.shop AND l.ord = o.no`): the joined rows come
// from a composite index's prefix per left row, and the hash join keys on
// the most selective equality. They read every row of a shop per left row
// and hashed on shop (O(n^2): 3 s at 20,000 rows). The results must match
// a join no index serves, whichever order the equalities are written in,
// for LEFT JOINs with NULL keys and inside a transaction.
func TestCompositeJoinKeys(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ord (id INT PRIMARY KEY, shop INT, no INT)")
	mustExec(t, db, ctx, "CREATE TABLE line (id INT PRIMARY KEY, shop INT, ord INT, qty INT, KEY k_so (shop, ord))")
	for i := 0; i < 400; i++ {
		mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO ord VALUES (%d, %d, %d)", i, i%5, i/2))
		if i%7 != 0 {
			mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO line VALUES (%d, %d, %d, %d)", i, i%5, i/2, i%3))
		}
	}
	mustExec(t, db, ctx, "INSERT INTO ord VALUES (1000, NULL, 3), (1001, 2, NULL)")
	mustExec(t, db, ctx, "INSERT INTO line VALUES (1000, NULL, 3, 9), (1001, 2, NULL, 9)")
	// The reference joins through expressions no index or hash key reads.
	ref := "SELECT o.id, l.id, l.qty FROM ord o %s JOIN line l ON l.shop + 0 = o.shop + 0 AND l.ord + 0 = o.no + 0 %s ORDER BY o.id, l.id"
	for _, c := range []struct{ kind, where, on string }{
		{"", "WHERE o.shop = 3", "l.shop = o.shop AND l.ord = o.no"},
		{"", "WHERE o.shop = 3", "l.ord = o.no AND l.shop = o.shop"},
		{"", "", "l.shop = o.shop AND l.ord = o.no"},
		{"LEFT", "WHERE o.id >= 390", "l.shop = o.shop AND l.ord = o.no"},
		{"LEFT", "", "o.no = l.ord AND o.shop = l.shop AND l.qty < 2"},
	} {
		q := fmt.Sprintf("SELECT o.id, l.id, l.qty FROM ord o %s JOIN line l ON %s %s ORDER BY o.id, l.id", c.kind, c.on, c.where)
		want := rowsToStr(t, db, ctx, fmt.Sprintf(ref, c.kind, c.where))
		if c.on == "o.no = l.ord AND o.shop = l.shop AND l.qty < 2" {
			want = rowsToStr(t, db, ctx, "SELECT o.id, l.id, l.qty FROM ord o LEFT JOIN line l ON l.shop + 0 = o.shop + 0 AND l.ord + 0 = o.no + 0 AND l.qty < 2 ORDER BY o.id, l.id")
		}
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s\n got  %.200s\n want %.200s", q, got, want)
		}
	}
	// A transaction's own rows join before COMMIT.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(ctx, "INSERT INTO line VALUES (5000, 3, 4, 7)"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "SELECT l.id FROM ord o JOIN line l ON l.shop = o.shop AND l.ord = o.no WHERE o.id = 8 ORDER BY l.id")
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
	if fmt.Sprint(ids) != "[8 5000]" {
		t.Errorf("in a transaction: %v, want lines 8 and 5000", ids)
	}
}
