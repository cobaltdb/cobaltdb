package engine

import "testing"

// YEAR(d) is an unsigned YEAR in MySQL 8.4: arithmetic going negative
// is 1690 (YEAR(d) - 2025), YEAR(d) + 0 is BIGINT UNSIGNED, and a
// unary minus or a DOUBLE or DECIMAL operand is signed.
func TestYearFunctionIsUnsigned(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got, want := queryRowsText(t, db, ctx, "SELECT YEAR('2024-01-01') - 1, -YEAR('2024-01-01'), YEAR('2024-01-01') - 2024.5, YEAR('2024-01-01') - 2025e0"), "2023,-2024,-0.5,-1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	for _, q := range []string{"SELECT YEAR('2024-01-01') - 2025", "SELECT YEAR('2024-01-01') * -1", "SELECT 0 - YEAR('2024-01-01')"} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil {
			t.Errorf("%s succeeded, want 1690", q)
		}
	}
	rows, err := db.Query(ctx, "SELECT YEAR('2024-01-01') + 0")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
	}
	if hints := rows.ColumnTypeHints(); len(hints) != 1 || hints[0] != "BIGINT UNSIGNED" {
		t.Errorf("YEAR(d) + 0 hints = %q, want BIGINT UNSIGNED", hints)
	}
}
