package engine

import (
	"strings"
	"testing"
)

// Arithmetic (also %) and SUM over binary, BLOB, ENUM, SET and JSON
// columns are DOUBLE, as are CEIL/FLOOR of temporal columns and
// ROUND/TRUNCATE of those without fractional digits; SUM of a TEXT or
// BLOB column reads it quietly, as MySQL does.
func TestStringColumnArithmeticIsDouble(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE scd (id INT PRIMARY KEY, b VARBINARY(10), bl BLOB, tx TEXT, e ENUM('a','bb'), st SET('x','y'), j JSON, dt DATE, ts TIMESTAMP NULL, dtm DATETIME(3), i INT)",
		"INSERT INTO scd VALUES (1, 'xy', 'z', 'hello', 'bb', 'x,y', '{}', '2024-01-02', '2024-01-02 03:04:05', '2024-01-02 03:04:05.678', 3)")
	rows, err := db.Query(ctx, "SELECT b + 1, bl * 2, tx % 2, e % 2, st % 2, ABS(j), CEIL(dt), FLOOR(dtm), ROUND(ts), TRUNCATE(dt, 1), SUM(b), i % 2 FROM scd GROUP BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	hints := rows.ColumnTypeHints()
	_ = rows.Close()
	for i := 0; i < 11; i++ {
		if i >= len(hints) || hints[i] != "DOUBLE" {
			t.Errorf("column %d: %v, want DOUBLE", i, hints)
		}
	}
	if len(hints) == 12 && hints[11] == "DOUBLE" {
		t.Errorf("i %% 2 is an integer: %v", hints)
	}
	_ = queryRowsText(t, db, ctx, "SELECT SUM(tx), AVG(b), SUM(bl) FROM scd")
	if w := queryRowsText(t, db, ctx, "SHOW WARNINGS"); strings.TrimSpace(w) != "" {
		t.Errorf("SUM of TEXT/BLOB warned: %q", w)
	}
}
