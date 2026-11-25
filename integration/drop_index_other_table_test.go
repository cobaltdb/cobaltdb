package integration

import (
	"strings"
	"testing"
)

// DROP INDEX k1 of a table without a k1 fails with 1091 even when another
// table has a k1: index names are catalog-wide, and the statement used to
// find and drop the other table's index.
func TestDropIndexOfAnotherTableRefused(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE ta (id INT PRIMARY KEY, c0 INT, KEY k1 (c0))")
	mustExec(t, db, ctx, "CREATE TABLE tb (id INT PRIMARY KEY, c0 INT, KEY k1 (c0))")
	mustExec(t, db, ctx, "ALTER TABLE tb DROP INDEX k1")
	for _, sql := range []string{"ALTER TABLE tb DROP INDEX k1", "DROP INDEX k1 ON tb", "ALTER TABLE tb DROP KEY k1"} {
		_, err := db.Exec(ctx, sql)
		if err == nil || !strings.Contains(err.Error(), "k1") {
			t.Errorf("%s: err = %v, want a missing-key error", sql, err)
		}
	}
	got := rowsToStr(t, db, ctx, "SELECT TABLE_NAME, INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME IN ('ta', 'tb') AND INDEX_NAME <> 'PRIMARY'")
	if got != "ta|k1" {
		t.Fatalf("indexes left: %q, want ta's k1", got)
	}
	// The other table's index still serves its lookups.
	mustExec(t, db, ctx, "INSERT INTO ta VALUES (1, 5), (2, 6)")
	if got := rowsToStr(t, db, ctx, "SELECT id FROM ta WHERE c0 = 6"); got != "2" {
		t.Fatalf("lookup: %q", got)
	}
}
