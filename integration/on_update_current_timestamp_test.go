package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestOnUpdateCurrentTimestamp: MySQL's column attribute
// ON UPDATE CURRENT_TIMESTAMP (mysqldump output, ORM schemas) was a parse
// error. It now refreshes the column when an UPDATE changes the row and
// does not assign the column itself, and survives a reopen.
func TestOnUpdateCurrentTimestamp(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "onupd.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, `CREATE TABLE u (id INT PRIMARY KEY, v INT, ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP)`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE o (id INT PRIMARY KEY, uid INT)`)
	mustExec(t, db, ctx, `CREATE TABLE seen (id INT PRIMARY KEY AUTO_INCREMENT, ts TEXT)`)
	mustExec(t, db, ctx, `CREATE TRIGGER u_seen AFTER UPDATE ON u FOR EACH ROW BEGIN INSERT INTO seen (ts) VALUES (NEW.ts); END`)
	mustExec(t, db, ctx, `INSERT INTO u VALUES (1, 1, '2000-01-01 00:00:00'), (2, 2, '2000-01-01 00:00:00'), (3, 3, '2000-01-01 00:00:00'), (4, 4, '2000-01-01 00:00:00'), (5, 5, '2000-01-01 00:00:00')`)
	mustExec(t, db, ctx, `INSERT INTO o VALUES (1, 5)`)

	mustExec(t, db, ctx, `UPDATE u SET v = 10 WHERE id = 1`)                             // changes the row
	mustExec(t, db, ctx, `UPDATE u SET v = 2 WHERE id = 2`)                              // no change
	mustExec(t, db, ctx, `UPDATE u SET v = 30, ts = '1999-09-09 09:09:09' WHERE id = 3`) // explicit value wins
	mustExec(t, db, ctx, `INSERT INTO u VALUES (4, 0, NULL) ON CONFLICT (id) DO UPDATE SET v = 40`)
	mustExec(t, db, ctx, `UPDATE u SET v = 50 FROM o WHERE o.uid = u.id`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT ts > '2020' FROM u WHERE id = 1`, "true"},
		{`SELECT ts FROM u WHERE id = 2`, "2000-01-01 00:00:00"},
		{`SELECT ts FROM u WHERE id = 3`, "1999-09-09 09:09:09"},
		{`SELECT v, ts > '2020' FROM u WHERE id = 4`, "40|true"},
		{`SELECT v, ts > '2020' FROM u WHERE id = 5`, "50|true"},
		// Triggers see the refreshed value in NEW: rows 1, 4 (upsert) and
		// 5 (UPDATE ... FROM); row 2 did not change and row 3 was assigned.
		{`SELECT COUNT(*), SUM(CASE WHEN ts > '2020' THEN 1 ELSE 0 END) FROM seen`, "5|3"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// TestOnUpdateInSchemaOutput: SHOW CREATE TABLE and DESCRIBE report the
// ON UPDATE attribute, so a dumped schema keeps it.
func TestOnUpdateInSchemaOutput(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE u (id INT PRIMARY KEY, ts TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP)`)
	got := rowsToStr(t, db, ctx, `SHOW CREATE TABLE u`)
	if !strings.Contains(got, "ON UPDATE CURRENT_TIMESTAMP") {
		t.Errorf("SHOW CREATE TABLE = %q, want ON UPDATE CURRENT_TIMESTAMP", got)
	}
	if got := rowsToStr(t, db, ctx, `DESCRIBE u`); !strings.Contains(got, "on update CURRENT_TIMESTAMP") {
		t.Errorf("DESCRIBE = %q, want on update CURRENT_TIMESTAMP in Extra", got)
	}
}
