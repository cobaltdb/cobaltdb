package engine

import (
	"strings"
	"testing"
)

// MIN/MAX of an UNSIGNED or BIT column keep its type in arithmetic, as in
// MySQL 8.4: MAX(u) + 0 past BIGINT stays exact, and MIN(u) - 1 at 0 is
// 1690 naming the aggregate.
func TestUnsignedAggregateArithmetic(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE ua (id INT PRIMARY KEY, u BIGINT UNSIGNED, b BIT(64))",
		"INSERT INTO ua VALUES (1, 18446744073709551615, 18446744073709551615), (2, 0, 0)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT MAX(u) + 0, MAX(u) * 1, MAX(b) + 0, MIN(u) + 1 FROM ua"), "18446744073709551615,18446744073709551615,18446744073709551615,1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for _, q := range []string{"SELECT MIN(u) - 1 FROM ua", "SELECT MIN(b) - 1 FROM ua", "SELECT ANY_VALUE(u) - 1 FROM ua WHERE id = 2"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "BIGINT UNSIGNED value is out of range in '(") {
			t.Errorf("%s: err = %v, want 1690 naming min()", q, err)
		}
	}
	// A BIT(64) value past BIGINT keeps the column's BIT type on the wire.
	rows, err := db.Query(ctx, "SELECT b FROM ua ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
	}
	if hints := rows.ColumnTypeHints(); len(hints) != 1 || !strings.HasPrefix(hints[0], "BIT") {
		t.Errorf("BIT(64) hints = %q, want BIT", hints)
	}
}
