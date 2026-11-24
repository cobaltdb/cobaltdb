package integration

import (
	"strings"
	"testing"
)

// A column a CHECK constraint reads cannot be renamed, its own column
// check included (MySQL 8.4: 3959, naming the first such check by name);
// CHANGE to the same name and checks implied by the type do not count.
func TestRenameColumnUsedByCheckRefused(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE q (a INT, b INT CHECK (b > 0), c INT, CONSTRAINT two CHECK (a < c), CONSTRAINT one CHECK (c <> 5), e ENUM('x','y'), u INT UNSIGNED)")
	for _, c := range []struct{ sql, want string }{
		{"ALTER TABLE q RENAME COLUMN b TO b2", "Check constraint 'q_chk_1' uses column 'b', hence column cannot be dropped or renamed."},
		{"ALTER TABLE q CHANGE c c3 INT", "Check constraint 'one' uses column 'c', hence column cannot be dropped or renamed."},
		{"ALTER TABLE q RENAME COLUMN a TO a2", "Check constraint 'two' uses column 'a', hence column cannot be dropped or renamed."},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: got %v, want %q", c.sql, err, c.want)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE q CHANGE c c INT UNSIGNED")
	mustExec(t, db, ctx, "ALTER TABLE q RENAME COLUMN e TO e2")
	mustExec(t, db, ctx, "ALTER TABLE q CHANGE u u2 INT UNSIGNED")
	if _, err := db.Exec(ctx, "INSERT INTO q (a, b, c, e2, u2) VALUES (1, 1, 2, 'z', 1)"); err == nil {
		t.Fatal("renamed ENUM column accepted a non-member")
	}
	mustExec(t, db, ctx, "INSERT INTO q (a, b, c, e2, u2) VALUES (1, 1, 2, 'y', 1)")
	if got := rowsToStr(t, db, ctx, "SELECT a, b, c, e2, u2 FROM q"); got != "1|1|2|y|1" {
		t.Fatalf("got %q", got)
	}
}
