package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// NULLs sorted last in ASC and first in DESC (PostgreSQL's order); MySQL,
// which the server speaks, sorts them first in ASC and last in DESC, so a
// client paging with ORDER BY ... LIMIT got other rows. Expected values are
// MySQL 8.4's.
func TestNullOrderingMatchesMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE n (id INT PRIMARY KEY, v INT, s VARCHAR(5))")
	mustExec(t, db, ctx, "INSERT INTO n VALUES (1,2,'b'),(2,NULL,NULL),(3,1,'a')")
	mustExec(t, db, ctx, "CREATE INDEX ns ON n (s)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT id FROM n ORDER BY v", "2;3;1"},
		{"SELECT id FROM n ORDER BY v DESC", "1;3;2"},
		{"SELECT v, COUNT(*) FROM n GROUP BY v ORDER BY v", "NULL|1;1|1;2|1"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY v) FROM n ORDER BY id", "1|3;2|1;3|2"},
		{"SELECT v FROM n UNION SELECT 5 ORDER BY 1", "NULL;1;2;5"},
		{"SELECT id FROM n ORDER BY s LIMIT 2", "2;3"},
		{"SELECT id FROM n ORDER BY s DESC LIMIT 3", "1;3;2"},
		{"SELECT id FROM (SELECT * FROM n) d ORDER BY v LIMIT 1", "2"},
		{"SELECT id FROM n ORDER BY v NULLS LAST", "3;1;2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
