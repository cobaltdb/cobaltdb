package engine

import (
	"context"
	"strings"
	"testing"
)

// Over the MySQL protocol an empty string written to a BIT column is 0,
// a BIGINT UNSIGNED past BIGINT is too long for it (1406), and text into
// a YEAR column whose leading number is no year is out of range (1264),
// as MySQL 8.4 does.
func TestBitEmptyTextAndYearTextRange(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE b (id INT PRIMARY KEY, b BIT(4), y YEAR, b8 BIT(64))",
		"INSERT INTO b (id, b) VALUES (1, '')",
		"INSERT INTO b (id, b8) VALUES (2, '')")
	for q, want := range map[string]string{
		"INSERT INTO b (id, b) VALUES (3, 18446744073709551615)": "too long",
		"INSERT INTO b (id, y) VALUES (4, '838:59:59')":          "Out of range",
		"INSERT INTO b (id, y) VALUES (5, '3000x')":              "Out of range",
		"INSERT INTO b (id, y) VALUES (6, '12abc')":              "Data truncated",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT HEX(b), HEX(b8) FROM b ORDER BY id"), "0,<nil> <nil>,0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
