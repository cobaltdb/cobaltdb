package integration

import (
	"strings"
	"testing"
)

// Statements are cached by their text, and RENAME COLUMN renamed, in
// place, an index's column list and CHECK expressions that were the cached
// CREATE INDEX / CREATE TABLE statement's own: running the same DDL again
// after DROP TABLE (re-running migrations, Laravel's way) created an index
// on the renamed column, which failed with "column not found", and a
// CHECK naming it, which then rejected every INSERT.
func TestRenameColumnDoesNotChangeCachedDDL(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	create := "CREATE TABLE cc (id INT PRIMARY KEY, a INT CHECK (a > 0), pages INT, CHECK (a < 100))"
	index := "ALTER TABLE cc ADD INDEX cc_ap (a, pages)"
	for i := 0; i < 2; i++ {
		mustExec(t, db, ctx, create)
		mustExec(t, db, ctx, index)
		mustExec(t, db, ctx, "INSERT INTO cc VALUES (1, 5, 7)")
		show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE cc")
		if !strings.Contains(show, "KEY `cc_ap` (`a`,`pages`)") || !strings.Contains(show, "CHECK ((`a` > 0))") {
			t.Fatalf("round %d:\n%s", i, show)
		}
		mustExec(t, db, ctx, "ALTER TABLE cc RENAME COLUMN pages TO page_count")
		// MySQL 8.4 refuses to rename a column a CHECK reads (3959).
		if _, err := db.Exec(ctx, "ALTER TABLE cc RENAME COLUMN a TO b"); err == nil || !strings.Contains(err.Error(), "hence column cannot be dropped or renamed") {
			t.Fatalf("round %d: rename of a CHECK column: %v", i, err)
		}
		mustExec(t, db, ctx, "DROP TABLE cc")
	}
}
