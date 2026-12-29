package engine

import (
	"strings"
	"testing"
)

// A negative DECIMAL that rounds to 0 is out of range for an UNSIGNED
// integer column, while a DOUBLE or a string stores 0, as in MySQL 8.4;
// an INSERT ... SELECT without FROM converts like INSERT ... VALUES.
func TestNegativeDecimalIntoUnsigned(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{"CREATE TABLE un (u INT UNSIGNED, b BIGINT UNSIGNED)", "INSERT INTO un VALUES (5, 5)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{"UPDATE un SET u = -0.3", "UPDATE un SET b = -2.25 / 7", "INSERT INTO un (u) VALUES (-0.001)", "INSERT INTO un (u) SELECT -0.3"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(strings.ToLower(err.Error()), "out of range") {
			t.Errorf("%s: got %v, want out of range", q, err)
		}
	}
	for _, q := range []string{"UPDATE un SET u = -0.3e0", "UPDATE un SET b = '-0.3'", "INSERT INTO un (u, b) SELECT CURDATE() - CURDATE(), -0.0"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT u, b FROM un ORDER BY u"), "0,0 0,0"; got != want {
		t.Errorf("rows: got %q, want %q", got, want)
	}
}
