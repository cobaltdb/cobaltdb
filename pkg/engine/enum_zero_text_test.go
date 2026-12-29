package engine

import (
	"context"
	"testing"
)

// TestEnumZeroTextStoresErrorValue: MySQL 8.4 reads a short digit string
// naming no ENUM member as the member's index, so '0' stores the error
// value (the empty string) without an error, also through ALTER TABLE ... MODIFY of a
// number column holding 0 (copied as text); the number 0 and the empty string stay 1265.
func TestEnumZeroTextStoresErrorValue(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx,
		"CREATE TABLE ez (id INT PRIMARY KEY, c ENUM('a','b','10'), d INT)",
		"INSERT INTO ez VALUES (1, 'a', 1), (2, '0', 2), (3, ' 00 ', 3)",
		"UPDATE ez SET c = '0' WHERE id = 1",
		"UPDATE ez SET d = 9 WHERE id = 2")
	for _, v := range []string{"0", "''", "'000000'"} {
		if _, err := db.Exec(ctx, "INSERT INTO ez VALUES (9, "+v+", 9)"); err == nil {
			t.Errorf("%s: stored, want 1265", v)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT id, c, c + 0, d FROM ez ORDER BY id"), "1,,0,1 2,,0,9 3,,0,3"; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
	execAll(t, db, ctx,
		"CREATE TABLE ey (id INT PRIMARY KEY, c TINYINT)",
		"INSERT INTO ey VALUES (1, 0), (2, 2)",
		"ALTER TABLE ey MODIFY c ENUM('a','b')")
	if got, want := queryRowsText(t, db, ctx, "SELECT c, c + 0 FROM ey ORDER BY id"), ",0 b,2"; got != want {
		t.Errorf("modified rows %q, want %q", got, want)
	}
}
