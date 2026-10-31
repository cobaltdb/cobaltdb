package engine

import (
	"context"
	"fmt"
	"testing"
)

// TestGroupByOrderByDirectionCorrectness pins the direction contract of the
// grouped-ORDER-BY path (catalog_aggregate.go applyGroupByOrderBy): for the
// mixed-type key corpus, ORDER BY k ASC must emit the keys in the
// comparator's documented ascending order (0 < 1 ≡ true < "false" < "n") and
// ORDER BY k DESC in the descending order. int64 1 and bool true are one
// group, as in MySQL, so there are four keys.
//
// Recorded observation (SAGE, not fixed — unprovable observable): the
// comparator carries a latent transitivity violation (0 ≡ false ≡ "false"
// yet 0 < "false" — the round-3/6 dual-representation shape via
// toFloat64's bool acceptance); it does not manifest in this corpus's
// sorted output because the tied element masks it, and no adversarial
// permutation through the public API produced a violating order.
func TestGroupByOrderByDirectionCorrectness(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()

	if _, err := db.Exec(ctx, "CREATE TABLE g (v INTEGER)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	// v branches map to the key corpus: 0→1, 1→"n", 2→true, 3→0, 4→"false"
	for _, v := range []int{0, 1, 2, 3, 4, 0, 1, 2, 3, 4, 0, 1, 2, 3, 4} {
		if _, err := db.Exec(ctx, "INSERT INTO g (v) VALUES (?)", v); err != nil {
			t.Fatalf("insert v=%d: %v", v, err)
		}
	}

	keySeq := func(desc bool) []interface{} {
		dir := "ASC"
		if desc {
			dir = "DESC"
		}
		q := "SELECT k, COUNT(*) FROM (SELECT CASE WHEN v = 0 THEN 1 WHEN v = 1 THEN 'n' WHEN v = 2 THEN true WHEN v = 3 THEN 0 ELSE 'false' END AS k FROM g) sub GROUP BY k ORDER BY k " + dir
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("query %s: %v", dir, err)
		}
		defer func() { _ = rows.Close() }()
		var keys []interface{}
		for rows.Next() {
			var k, cnt interface{}
			if err := rows.Scan(&k, &cnt); err != nil {
				t.Fatalf("scan: %v", err)
			}
			keys = append(keys, k)
		}
		if len(keys) != 4 {
			t.Fatalf("%s: got %d groups (%v), want 4", dir, len(keys), keys)
		}
		return keys
	}

	// true and 1 are one key (MySQL's TRUE is 1): 0 < 1 < "false" < "n".
	seq := func(keys []interface{}) string { return fmt.Sprint(keys...) }
	if got := seq(keySeq(false)); got != fmt.Sprint(int64(0), int64(1), "false", "n") && got != fmt.Sprint(int64(0), true, "false", "n") {
		t.Fatalf("ASC: %s", got)
	}
	if got := seq(keySeq(true)); got != fmt.Sprint("n", "false", int64(1), int64(0)) && got != fmt.Sprint("n", "false", true, int64(0)) {
		t.Fatalf("DESC: %s", got)
	}
}
