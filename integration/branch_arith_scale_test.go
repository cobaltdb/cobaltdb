package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestBranchOperandDecimalScale pins MySQL 8.4's result scale of
// arithmetic over IF/CASE: the operand has its widest branch's scale, so
// IF(vip, price, 0) * qty is DECIMAL(.., 2) (21.00, 0.00 on the wire) and
// IF(vip, price, 0) / 2 has scale 6; it was untyped and sent as the
// row's float (21, 0, 5.25).
func TestBranchOperandDecimalScale(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE it (id INT PRIMARY KEY, price DECIMAL(8,2), qty INT, vip TINYINT)")
	mustExec(t, db, ctx, "INSERT INTO it VALUES (1, 10.50, 2, 1), (2, 3.00, 5, 0)")
	rows, err := db.Query(ctx, "SELECT IF(vip, price, 0) * qty, CASE WHEN vip THEN price ELSE 0 END * qty, IF(vip, price, 0) / 2, CASE WHEN qty > 1 THEN qty ELSE 0.5 END * 2 FROM it")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	hints := rows.ColumnTypeHints()
	want := []string{",2)", ",2)", ",6)", ",1)"}
	if len(hints) != len(want) {
		t.Fatalf("hints = %v", hints)
	}
	for i, w := range want {
		if !strings.HasPrefix(hints[i], "DECIMAL") || !strings.HasSuffix(hints[i], w) {
			t.Errorf("column %d hint = %q, want DECIMAL(..%s", i, hints[i], w)
		}
	}
}
