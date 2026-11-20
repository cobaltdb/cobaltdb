package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestViewStarFrozenAtCreate pins MySQL's view semantics for `*`: it is
// expanded when the view is created, so a column added to the table later
// is not the view's, and a dropped column makes the view invalid (1356,
// also from CHECK TABLE). The view used to grow the new column and fail
// with the statement's "Unknown column".
func TestViewStarFrozenAtCreate(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE vb (id INT PRIMARY KEY, a INT, s VARCHAR(10))")
	mustExec(t, db, ctx, "CREATE TABLE vc (id INT PRIMARY KEY, note VARCHAR(10))")
	mustExec(t, db, ctx, "INSERT INTO vb VALUES (1, 10, 'x'), (2, 20, 'y')")
	mustExec(t, db, ctx, "INSERT INTO vc VALUES (1, 'n1')")
	mustExec(t, db, ctx, "CREATE VIEW vs AS SELECT * FROM vb")
	mustExec(t, db, ctx, "CREATE VIEW vj AS SELECT b.*, c.note FROM vb b LEFT JOIN vc c ON c.id = b.id")
	if _, err := db.Exec(ctx, "CREATE VIEW vd AS SELECT * FROM vb JOIN vc ON vc.id = vb.id"); err == nil || !strings.Contains(err.Error(), "Duplicate column name 'id'") {
		t.Errorf("CREATE VIEW with duplicate star columns: %v, want Duplicate column name 'id'", err)
	}
	mustExec(t, db, ctx, "ALTER TABLE vb ADD COLUMN extra INT DEFAULT 7")
	if got := rowsToStr(t, db, ctx, "SELECT * FROM vs ORDER BY id"); got != "1|10|x;2|20|y" {
		t.Errorf("view grew the new column: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM vj ORDER BY id"); got != "1|10|x|n1;2|20|y|NULL" {
		t.Errorf("qualified star view: %s", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE vb DROP COLUMN s")
	if _, err := db.Query(ctx, "SELECT * FROM vs"); err == nil || !strings.Contains(err.Error(), "View 'vs' references invalid table(s) or column(s)") {
		t.Errorf("view over a dropped column: %v, want 1356", err)
	}
	if got := rowsToStr(t, db, ctx, "CHECK TABLE vs"); !strings.Contains(got, "references invalid") || !strings.Contains(got, "Corrupt") {
		t.Errorf("CHECK TABLE of an invalid view = %s", got)
	}
	mustExec(t, db, ctx, "CREATE VIEW vok AS SELECT id FROM vb")
	if got := rowsToStr(t, db, ctx, "CHECK TABLE vok"); !strings.HasSuffix(got, "|check|status|OK") {
		t.Errorf("CHECK TABLE of a valid view = %s", got)
	}
}
