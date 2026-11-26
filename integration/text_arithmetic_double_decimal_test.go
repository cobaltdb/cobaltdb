package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Arithmetic with a text operand is DOUBLE in MySQL 8.4, also next to a
// DECIMAL column: '0.1' + d of 0.20 is 0.30000000000000004, and a
// DECIMAL past 15 digits plus '0.0001' is a double. The decimal rounding
// and the exact DECIMAL path ran for text operands too, and the column was
// declared a string.
func TestTextArithmeticWithDecimalIsDouble(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE ta (id INT PRIMARY KEY, s VARCHAR(10), d DECIMAL(6,2), b DECIMAL(17,4))",
		"INSERT INTO ta VALUES (1, '0.1', 0.20, 1234567890123.4567), (2, '3', 1.50, 0.2000)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT s + 0.2, s + d, d - s, '0.1' + d, s * 2 FROM ta ORDER BY id"),
		"0.30000000000000004|0.30000000000000004|0.1|0.30000000000000004|0.2;3.2|4.5|-1.5|1.6|6"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT b + '0.0001', s + d FROM ta ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if hints := rows.ColumnTypeHints(); len(hints) != 2 || hints[0] != "DOUBLE" || hints[1] != "DOUBLE" {
		t.Errorf("column types %v, want DOUBLE, DOUBLE", hints)
	}
	for rows.Next() {
		var a, b interface{}
		if err := rows.Scan(&a, &b); err != nil {
			t.Fatal(err)
		}
		if _, ok := a.(float64); !ok {
			t.Errorf("b + '0.0001' is %T (%v), want a float64", a, a)
		}
	}
}
