package engine

import (
	"context"
	"strings"
	"testing"
)

// YEAR and BIT are unsigned in MySQL: y + 1 and b + 0 are BIGINT
// UNSIGNED and y - 3000 is error 1690 (it returned -1099). A temporal
// value + 0 is a DECIMAL of its digits (DATETIME(6) + 0 is DECIMAL(21,6),
// TIME(3) + 0 DECIMAL(11,3); they were DECIMAL(65,s)).
func TestYearBitUnsignedAndTemporalDecimal(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE yb (id INT PRIMARY KEY, y YEAR, b BIT(10), t TIME(3), dt DATETIME(6), ts TIMESTAMP(2) NULL)",
		"INSERT INTO yb VALUES (1, 1901, b'1111111111', '-838:59:59.000', '1000-01-01 00:00:00.000001', '1970-01-01 00:00:01.99')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := db.Query(ctx, "SELECT y + 1, b + 0, t + 0, dt + 0, ts + 0 FROM yb")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows.ColumnTypeHints(), "|")
	rows.Close()
	if want := "BIGINT UNSIGNED|BIGINT UNSIGNED|DECIMAL(11,3)|DECIMAL(21,6)|DECIMAL(17,2)"; got != want {
		t.Errorf("hints = %q, want %q", got, want)
	}
	for _, q := range []string{"SELECT y - 3000 FROM yb", "SELECT b - 2000 FROM yb"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
			t.Errorf("%s: no error", q)
			continue
		}
		if !strings.Contains(err.Error(), "BIGINT UNSIGNED value is out of range") {
			t.Errorf("%s: %v", q, err)
		}
	}
	if got := rowsToStrEngine(t, db, "SELECT 2026 - y FROM yb"); got != "125" {
		t.Errorf("2026 - y = %s", got)
	}
}
