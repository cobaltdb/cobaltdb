package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ROUND(1.005, 2) returned 1 (1.005 is 1.00499... as a float, and
// f*100 rounded down); MySQL rounds the decimal value: 1.01. Prices stored
// in DECIMAL columns hit this. Expected values are MySQL 8.4's.
func TestRoundUsesDecimalValue(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	got := rowsToStr(t, db, ctx, "SELECT ROUND(1.005, 2), ROUND(2.675, 2), ROUND(-1.005, 2), ROUND(2.5), ROUND(-2.5), ROUND(123.456, -1), ROUND(0.285, 2)")
	if want := "1.01|2.68|-1.01|3|-3|120|0.29"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE p (id INT PRIMARY KEY, price DECIMAL(10,3))")
	mustExec(t, db, ctx, "INSERT INTO p VALUES (1, 1.005), (2, 2.675)")
	if got := rowsToStr(t, db, ctx, "SELECT ROUND(price, 2) FROM p ORDER BY id"); got != "1.01;2.68" {
		t.Errorf("ROUND over a DECIMAL column: %q, want 1.01;2.68", got)
	}
}
