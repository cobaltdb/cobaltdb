package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestLimitAllRowsIdiom pins MySQL's documented "all rows from the
// offset" idiom, LIMIT 18446744073709551615, which Laravel and Doctrine
// send for an offset without a limit; it failed with "LIMIT must be a
// non-negative integer".
func TestLimitAllRowsIdiom(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE q (id INT PRIMARY KEY, g INT)")
	mustExec(t, db, ctx, "INSERT INTO q VALUES (1, 1), (2, 1), (3, 2), (4, 2), (5, 3)")
	for q, want := range map[string]string{
		"SELECT id FROM q ORDER BY id LIMIT 18446744073709551615 OFFSET 3":                                       "4;5",
		"SELECT id FROM q ORDER BY id LIMIT 2, 18446744073709551615":                                             "3;4;5",
		"SELECT g, COUNT(*) FROM q GROUP BY g ORDER BY g LIMIT 18446744073709551615":                             "1|2;2|2;3|1",
		"SELECT id FROM (SELECT id FROM q ORDER BY id LIMIT 1, 18446744073709551615) d ORDER BY id DESC LIMIT 1": "5",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	mustExec(t, db, ctx, "UPDATE q SET g = 0 ORDER BY id LIMIT 18446744073709551615")
	mustExec(t, db, ctx, "DELETE FROM q WHERE id > 3 ORDER BY id LIMIT 18446744073709551615")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*), SUM(g) FROM q"); got != "3|0" {
		t.Errorf("after UPDATE/DELETE: %s", got)
	}
}
