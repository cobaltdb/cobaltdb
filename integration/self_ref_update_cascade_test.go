package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSelfReferentialUpdateCascadeIsRestrict pins MySQL 8.4 (InnoDB):
// ON UPDATE CASCADE / SET NULL never cascades into the table being
// updated, it acts as RESTRICT (1451) - for other rows and for a row
// referencing itself - while self-referential ON DELETE CASCADE still
// cascades, and FOREIGN_KEY_CHECKS=0 skips the check. The update used to
// be cascaded.
func TestSelfReferentialUpdateCascadeIsRestrict(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE c (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES c(id) ON UPDATE CASCADE ON DELETE CASCADE)")
	mustExec(t, db, ctx, "INSERT INTO c VALUES (1, NULL), (2, 1), (5, 5)")
	mustExec(t, db, ctx, "UPDATE c SET id = 3 WHERE id = 2") // nothing references 2
	for _, q := range []string{"UPDATE c SET id = 6 WHERE id = 5", "UPDATE c SET id = 9 WHERE id = 1"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "referenced row exists") {
			t.Errorf("%s: %v, want 1451", q, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT id, p FROM c ORDER BY id"), "1|NULL;3|1;5|5"; got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 0")
	mustExec(t, db, ctx, "UPDATE c SET id = 7 WHERE id = 5")
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 1")
	mustExec(t, db, ctx, "DELETE FROM c WHERE id = 1")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, p FROM c ORDER BY id"), "7|5"; got != want {
		t.Errorf("after delete cascade = %q, want %q", got, want)
	}
}
