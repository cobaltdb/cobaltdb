package integration

import (
	"strings"
	"testing"
)

// A generated column takes no DEFAULT (1221), and MODIFY turns a STORED
// generated column into an ordinary one (values kept) or an ordinary
// column into a STORED generated one (computed), as MySQL 8.4 does; only
// VIRTUAL columns refuse it (3106).
func TestGeneratedColumnModifyAndDefault(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE y3 (id INT PRIMARY KEY, c INT, g INT AS (id + 1) STORED, v INT AS (id + 2) VIRTUAL)")
	mustExec(t, db, ctx, "INSERT INTO y3 (id, c) VALUES (1, 5)")
	for _, c := range []struct{ sql, want string }{
		{"CREATE TABLE y10 (a INT, c INT AS (a) DEFAULT NULL)", "Incorrect usage of DEFAULT and generated column"},
		{"ALTER TABLE y3 ADD COLUMN z INT AS (id) DEFAULT 1", "Incorrect usage of DEFAULT and generated column"},
		{"ALTER TABLE y3 ALTER COLUMN g SET DEFAULT 2", "Incorrect usage of DEFAULT and generated column"},
		{"ALTER TABLE y3 MODIFY c INT AS (id + 3) VIRTUAL", "Changing the STORED status"},
		{"ALTER TABLE y3 CHANGE v v2 INT", "Changing the STORED status"},
	} {
		if _, err := db.Exec(ctx, c.sql); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.sql, err, c.want)
		}
	}
	mustExec(t, db, ctx, "ALTER TABLE y3 MODIFY c INT AS (id + 3) STORED")
	mustExec(t, db, ctx, "ALTER TABLE y3 MODIFY g BIGINT NOT NULL DEFAULT 7")
	mustExec(t, db, ctx, "INSERT INTO y3 (id) VALUES (2)")
	if got := rowsToStr(t, db, ctx, "SELECT id, c, g, v FROM y3 ORDER BY id"); got != "1|4|2|3;2|5|7|4" {
		t.Fatalf("rows = %q", got)
	}
}
