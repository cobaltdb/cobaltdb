package engine

import (
	"context"
	"strings"
	"testing"
)

// FLOOR/CEIL of a DECIMAL with more than 18 digits (its integer digits,
// one more with a fraction) is a DECIMAL(n,0), as in MySQL; up to 18 a
// BIGINT. Expressions over it keep the DECIMAL type.
func TestFloorCeilOfWideDecimalIsDecimal(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE dq (id INT PRIMARY KEY, a DECIMAL(18,1), b DECIMAL(19,1), c DECIMAL(18,0), d DECIMAL(19,0), e DECIMAL(32,12))",
		"INSERT INTO dq VALUES (1, 1.5, 1.5, 1, 1, -73.9)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT CEIL(a), CEIL(b), CEIL(c), FLOOR(d), CEIL(e), FLOOR(-2.25) * CEIL(e), -CEIL(b), CEIL(-2.25) FROM dq")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	want := []string{"", "DECIMAL(19,0)", "", "DECIMAL(19,0)", "DECIMAL(21,0)", ",0)", ",0)", ""}
	for i, h := range rows.ColumnTypeHints() {
		switch {
		case want[i] == "":
			if strings.HasPrefix(h, "DECIMAL(") {
				t.Errorf("column %d: hint %s, want no DECIMAL", i, h)
			}
		case strings.HasPrefix(want[i], ","):
			if !strings.HasPrefix(h, "DECIMAL(") || !strings.HasSuffix(h, want[i]) {
				t.Errorf("column %d: hint %s, want a DECIMAL ending %s", i, h, want[i])
			}
		case h != want[i]:
			t.Errorf("column %d: hint %s, want %s", i, h, want[i])
		}
	}
}
