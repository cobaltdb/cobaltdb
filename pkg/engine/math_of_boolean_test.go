package engine

import (
	"context"
	"testing"
)

// TestMathOfBooleanIsInteger: TRUE and a predicate's value are the
// integers 1/0 to ABS, ROUND, TRUNCATE and FLOOR, as in MySQL 8.4; ABS(TRUE)
// and ROUND(1 = 1) were DOUBLE.
func TestMathOfBooleanIsInteger(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	rows, err := db.Query(ctx, "SELECT ABS(TRUE), ROUND(1 = 1), TRUNCATE(FALSE, 1), FLOOR(1 < 2)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no row")
	}
	vals := make([]interface{}, 4)
	ptrs := make([]interface{}, 4)
	for i := range vals {
		ptrs[i] = &vals[i]
	}
	if err := rows.Scan(ptrs...); err != nil {
		t.Fatal(err)
	}
	for i, want := range []int64{1, 1, 0, 1} {
		if n, ok := vals[i].(int64); !ok || n != want {
			t.Errorf("column %d: %T %v, want int64 %d", i, vals[i], vals[i], want)
		}
	}
}
