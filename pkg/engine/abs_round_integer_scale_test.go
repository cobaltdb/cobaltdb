package engine

import (
	"context"
	"strings"
	"testing"
)

// ABS, ROUND and TRUNCATE of an integer are integer operands: ABS(3) + d
// has d's DECIMAL scale (8.370000...), as in MySQL; it lost the scale.
// So is COALESCE(NULL, 3): d - COALESCE(NULL, 3) keeps d's scale.
func TestAbsRoundOfIntegerKeepDecimalScale(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, q := range []string{"CREATE TABLE dz (id INT PRIMARY KEY, d DECIMAL(65,30), i INT)", "INSERT INTO dz VALUES (1, 5.37, -4)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT ABS(3) + d, ROUND(3) + d, ABS(-3) * d, TRUNCATE(7, -1) + 0.5, ROUND(i, -1) / 3, ABS(i), d - COALESCE(NULL, 3), COALESCE(NULL, 3) FROM dz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	want := []string{",30)", ",30)", ",30)", ",1)", ",4)", "", ",30)", ""}
	for i, h := range rows.ColumnTypeHints() {
		if want[i] == "" {
			if strings.HasPrefix(h, "DECIMAL(") {
				t.Errorf("column %d: hint %s, want no DECIMAL", i, h)
			}
		} else if !strings.HasPrefix(h, "DECIMAL(") || !strings.HasSuffix(h, want[i]) {
			t.Errorf("column %d: hint %s, want a DECIMAL ending %s", i, h, want[i])
		}
	}
}
