package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLAlterTable: the ALTER TABLE forms migrations emit were parse
// errors: ADD/DROP INDEX|KEY, ADD UNIQUE, MODIFY, CHANGE, ALTER COLUMN ...
// DEFAULT, FIRST/AFTER, several actions in one statement, table options,
// and RENAME TABLE.
func TestMySQLAlterTable(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "alter.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY AUTO_INCREMENT, v INT, w TEXT, e VARCHAR(20))",
		"INSERT INTO a (v, w, e) VALUES (10, '7', 'x'), (20, '8', 'y')",
		"ALTER TABLE a ADD INDEX a_v (v), ADD UNIQUE KEY a_e (e), ADD KEY (w)",
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"indexes added", `SELECT index_name, non_unique FROM information_schema.statistics WHERE table_name = 'a' ORDER BY 1`,
			"a_e|0;a_v|1;PRIMARY|0;w|1"},
	})
	if _, err := db.Exec(ctx, "INSERT INTO a (v, w, e) VALUES (30, '9', 'x')"); err == nil {
		t.Error("ADD UNIQUE KEY did not enforce uniqueness")
	}

	// MODIFY converts the stored values; the index on w follows.
	mustExec(t, db, ctx, "ALTER TABLE a MODIFY COLUMN w BIGINT NOT NULL DEFAULT 0")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"modified type", `SELECT id, w + 1 FROM a WHERE w >= 7 ORDER BY id`, "1|8;2|9"},
	})
	if _, err := db.Exec(ctx, "ALTER TABLE a MODIFY e INT"); err == nil {
		t.Error("MODIFY to INT accepted the value 'x'")
	}

	// Rolled back: type, rows and the new column position are restored.
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "ALTER TABLE a MODIFY w TEXT")
	mustExec(t, db, ctx, "ALTER TABLE a ADD COLUMN z INT FIRST")
	mustExec(t, db, ctx, "ROLLBACK")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rolled back", `SELECT * FROM a ORDER BY id`, "1|10|7|x;2|20|8|y"},
	})

	for _, s := range []string{
		"ALTER TABLE a CHANGE COLUMN w w2 INT, ALTER COLUMN v SET DEFAULT 3",
		"ALTER TABLE a ADD COLUMN x INT DEFAULT 5 AFTER id, DROP INDEX a_v, ENGINE=InnoDB, AUTO_INCREMENT=100",
		"INSERT INTO a (w2, e) VALUES (9, 'z')",
		"INSERT INTO a VALUES (200, 6, 7, 8, 'q')", // positional: id, x, v, w2, e
		"RENAME TABLE a TO b",
	} {
		mustExec(t, db, ctx, s)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"after reopen", `SELECT * FROM b ORDER BY id`, "1|5|10|7|x;2|5|20|8|y;100|5|3|9|z;200|6|7|8|q"},
		{"indexes", `SELECT index_name FROM information_schema.statistics WHERE table_name = 'b' ORDER BY 1`, "a_e;PRIMARY;w"},
	})
}
