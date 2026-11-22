package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestWindowAndFloorResultTypes pins MySQL 8.4's result types: ROW_NUMBER,
// RANK, DENSE_RANK and NTILE are BIGINT UNSIGNED, LAG/LEAD/FIRST_VALUE
// and CASE keep their DECIMAL argument's precision (DECIMAL(8,2), not
// DECIMAL(65,2)), and FLOOR/CEIL of a DECIMAL are integers (they were
// DOUBLEs: clients read 9 as 9.0).
func TestWindowAndFloorResultTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE r (id INT PRIMARY KEY, price DECIMAL(8,2), x DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO r VALUES (1, 9.99, 2.5), (2, 0.5, 1.5)")
	rows, err := db.Query(ctx, "SELECT ROW_NUMBER() OVER (), RANK() OVER (ORDER BY id), NTILE(2) OVER (), LAG(price) OVER (ORDER BY id), FIRST_VALUE(price) OVER (), CASE WHEN id > 1 THEN price END, FLOOR(price), CEIL(price), FLOOR(x) FROM r ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	var first []interface{}
	for rows.Next() {
		vals := make([]interface{}, 9)
		ptrs := make([]interface{}, 9)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first = vals
		}
	}
	rows.Close()
	want := []string{"BIGINT UNSIGNED", "BIGINT UNSIGNED", "BIGINT UNSIGNED", "DECIMAL(8,2)", "DECIMAL(8,2)", "DECIMAL(8,2)", "BIGINT", "BIGINT", "DOUBLE"}
	for i, w := range want {
		if i >= len(hints) || !strings.EqualFold(hints[i], w) {
			t.Errorf("column %d hint = %v, want %s", i, hints, w)
		}
	}
	if len(first) == 9 {
		if _, ok := first[6].(int64); !ok {
			t.Errorf("FLOOR(price) = %T %v, want int64", first[6], first[6])
		}
		if _, ok := first[8].(float64); !ok {
			t.Errorf("FLOOR(x) = %T %v, want float64", first[8], first[8])
		}
	}
}
