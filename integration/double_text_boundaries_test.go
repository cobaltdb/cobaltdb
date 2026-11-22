package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestDoubleTextBoundaries pins MySQL 8.4's text of doubles at the edges
// of its fixed notation: a DOUBLE column holding exactly 1e15 is 1e15
// like 1.5e15 (rows decoded it as the integer 1000000000000000), and JSON
// writes small doubles in fixed notation down to 1e-15 ([0.0000001]; the
// JSON encoder's 1e-7 began below 1e-6) and whole ones from 1e15 up in
// exponent form.
func TestDoubleTextBoundaries(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dd (id INT PRIMARY KEY, d DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO dd VALUES (1, 1e15), (2, -1e15), (3, 1.5e15), (4, 2e-7)")
	for q, want := range map[string]string{
		"SELECT CONCAT(d), CAST(d AS CHAR) FROM dd ORDER BY id": "1e15|1e15;-1e15|-1e15;1.5e15|1.5e15;0.0000002|0.0000002",
		"SELECT JSON_ARRAYAGG(d) FROM dd":                       "[1e15, -1e15, 1.5e15, 0.0000002]",
		"SELECT JSON_ARRAY(1e-7, 1e-15, 1e-16, 1.234e-7)":       "[0.0000001, 0.000000000000001, 1e-16, 0.0000001234]",
		"SELECT JSON_OBJECT('a', 1e-9)":                         `{"a": 0.000000001}`,
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
