package engine

import (
	"context"
	"testing"
)

// TestYearRefusesNegativeFractions: a negative number written to a YEAR
// column is out of range (1264) in MySQL 8.4 even when it rounds or
// truncates to zero (-0.3, -0.3e0, -2.250 / 7); it stored the year 0000.
func TestYearRefusesNegativeFractions(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := WithSession(context.Background(), NewSession())
	execAll(t, db, ctx, "CREATE TABLE yn (id INT PRIMARY KEY AUTO_INCREMENT, c YEAR)")
	for _, v := range []string{"-0.3", "-0.3e0", "-2.250 / 7", "-0.5"} {
		if _, err := db.Exec(ctx, "INSERT INTO yn (c) VALUES ("+v+")"); err == nil {
			t.Errorf("%s: stored, want out of range", v)
		}
	}
	execAll(t, db, ctx, "INSERT INTO yn (c) VALUES (-0.0), (99.9e0), ('-0.3')")
	if got, want := queryRowsText(t, db, ctx, "SELECT c FROM yn ORDER BY id"), "0 1999 0"; got != want {
		t.Errorf("rows %q, want %q", got, want)
	}
}
