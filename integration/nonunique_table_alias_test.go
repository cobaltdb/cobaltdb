package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestNonUniqueTableAlias pins MySQL 8.4's 1066: a FROM clause naming two
// tables or views alike (FROM u, u; u JOIN u) is refused; it ran as a
// cross product whose u.col references read one side. Aliases compare
// case-sensitively, and a derived table may share a table's name.
func TestNonUniqueTableAlias(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE u (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "INSERT INTO u VALUES (1), (2)")
	for _, q := range []string{
		"SELECT * FROM u, u",
		"SELECT COUNT(*) FROM u JOIN u x ON 1 JOIN u ON 1",
		"SELECT COUNT(*) FROM u a LEFT JOIN u a ON a.id = a.id",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), "Not unique table/alias: '") {
			t.Errorf("%s: err = %v, want Not unique table/alias", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT COUNT(*) FROM u a JOIN u A ON a.id = A.id": "2",
		"SELECT COUNT(*) FROM u JOIN (SELECT 1 id) u ON 1": "2",
		"SELECT COUNT(*) FROM u JOIN u x ON u.id = x.id":   "2",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
