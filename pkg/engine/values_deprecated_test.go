package engine

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// VALUES(col) warns as MySQL 8.4 does: once per call in ON DUPLICATE KEY
// UPDATE (1287), and outside it it is NULL (1681).
func TestValuesFunctionDeprecationWarnings(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	ctx := WithSession(context.Background(), sess)
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT)",
		"INSERT INTO t VALUES (1, 1, 1)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	values := func() (n1287, n1681 int) {
		for _, d := range sess.Diagnostics() {
			if d.Message == query.ValuesFunctionDeprecated.Error() {
				n1287++
			} else if d.Message == query.ValuesFunctionNoReplacement.Error() {
				n1681++
			}
		}
		return
	}
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (1, 2, 3), (2, 3, 4) ON DUPLICATE KEY UPDATE a = VALUES(a), b = VALUES(b) + 1"); err != nil {
		t.Fatal(err)
	}
	if a, b := values(); a != 2 || b != 0 {
		t.Errorf("ON DUPLICATE KEY UPDATE: %d 1287 and %d 1681 warnings, want 2 and 0", a, b)
	}
	if _, err := db.Exec(ctx, "INSERT INTO t VALUES (7, 1, 1) AS n ON DUPLICATE KEY UPDATE a = n.a"); err != nil {
		t.Fatal(err)
	}
	if a, b := values(); a != 0 || b != 0 {
		t.Errorf("row alias: %d and %d warnings, want none", a, b)
	}
	if got := queryRowsText(t, db, ctx, "SELECT VALUES(a) FROM t WHERE id = 1"); got != "<nil>" {
		t.Errorf("SELECT VALUES(a): got %q, want NULL", got)
	}
	if a, b := values(); a != 0 || b != 1 {
		t.Errorf("SELECT: %d 1287 and %d 1681 warnings, want 0 and 1", a, b)
	}
	if got := queryRowsText(t, db, ctx, "SELECT a, b FROM t WHERE id = 1"); got != "2,4" {
		t.Errorf("upserted row: got %q, want 2,4", got)
	}
}
