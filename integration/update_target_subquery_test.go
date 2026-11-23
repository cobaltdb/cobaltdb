package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A MySQL session refuses an UPDATE, DELETE or INSERT ... VALUES whose
// subquery reads the table it changes, as MySQL does (1093), unless a
// derived table reads it; such statements ran. The embedded API keeps
// allowing them, as SQLite and PostgreSQL do.
func TestUpdateTargetInSubquery(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.NewSession()
	sess.SetSequentialUpdateSet(true) // as the MySQL protocol sets it
	ctx := engine.WithSession(context.Background(), sess)
	mustExec(t, db, ctx, "CREATE TABLE u9 (id INT PRIMARY KEY, g INT, n INT)")
	mustExec(t, db, ctx, "CREATE TABLE v9 (id INT PRIMARY KEY, uid INT)")
	mustExec(t, db, ctx, "INSERT INTO u9 VALUES (1,1,0),(2,1,0),(3,2,0)")
	mustExec(t, db, ctx, "INSERT INTO v9 VALUES (1,1),(2,3)")
	for _, q := range []string{
		"UPDATE u9 SET n = (SELECT COUNT(*) FROM u9 x WHERE x.g = u9.g)",
		"UPDATE u9 SET n = 5 WHERE id IN (SELECT uid FROM v9 WHERE uid IN (SELECT id FROM u9 WHERE g = 1))",
		"DELETE FROM u9 WHERE EXISTS (SELECT 1 FROM u9 a WHERE a.id > u9.id)",
		"INSERT INTO u9 VALUES ((SELECT MAX(id) + 1 FROM u9), 1, 0)",
		"UPDATE u9 JOIN v9 ON v9.uid = u9.id SET u9.n = 9 WHERE u9.id IN (SELECT id FROM u9)",
		"DELETE v9 FROM u9 JOIN v9 ON v9.uid = u9.id WHERE v9.id IN (SELECT id FROM v9)",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "You can't specify target table") {
			t.Errorf("%s: %v, want 1093", q, err)
		}
	}
	for _, q := range []string{
		"UPDATE u9 SET n = (SELECT c FROM (SELECT COUNT(*) c FROM u9) d)",
		"DELETE FROM u9 WHERE id IN (SELECT id FROM (SELECT id FROM u9 WHERE g = 2) d)",
		"INSERT INTO u9 SELECT MAX(id) + 10, 1, 0 FROM u9",
		"UPDATE u9 JOIN v9 ON v9.uid = u9.id SET u9.n = 9 WHERE v9.id IN (SELECT id FROM v9)",
	} {
		mustExec(t, db, ctx, q)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, n FROM u9 ORDER BY id"); got != "1|9;2|3;12|0" {
		t.Errorf("rows: %s", got)
	}
	// The embedded API (no MySQL session) runs them.
	mustExec(t, db, context.Background(), "UPDATE u9 SET n = (SELECT COUNT(*) FROM u9 x WHERE x.g = u9.g)")
}
