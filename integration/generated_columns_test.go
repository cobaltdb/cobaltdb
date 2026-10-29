package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Generated columns ([GENERATED ALWAYS] AS (expr) [VIRTUAL | STORED])
// failed to parse, so schemas using them (and mysqldump output of such
// schemas) could not be created. They are now computed on every write,
// survive a reopen, and reject explicit values like MySQL.
func TestGeneratedColumns(t *testing.T) {
	path := filepath.Join(t.TempDir(), "gen.db")
	ctx := context.Background()
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustExec(t, db, ctx, `CREATE TABLE g (id INTEGER PRIMARY KEY, a INTEGER,
		b INTEGER GENERATED ALWAYS AS (a * 2) VIRTUAL,
		c VARCHAR(20) AS (CONCAT('x', b)) STORED NOT NULL)`)
	mustExec(t, db, ctx, `INSERT INTO g (id, a) VALUES (1, 5)`)
	mustExec(t, db, ctx, `INSERT INTO g VALUES (2, '7', DEFAULT, DEFAULT)`)
	mustExec(t, db, ctx, `CREATE INDEX g_b ON g (b)`)

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"computed", `SELECT * FROM g ORDER BY id`, "1|5|10|x10;2|7|14|x14"},
		{"indexed", `SELECT id FROM g WHERE b = 14`, "2"},
		{"extra", `SELECT COLUMN_NAME, EXTRA, GENERATION_EXPRESSION FROM information_schema.columns WHERE TABLE_NAME = 'g' AND COLUMN_NAME = 'b'`, "b|STORED GENERATED|(a * 2)"},
	})
	for _, bad := range []struct{ sql, want string }{
		{`INSERT INTO g (id, a, b) VALUES (3, 1, 9)`, "value specified for generated column 'b'"},
		{`INSERT INTO g VALUES (3, 1, 2, 'x2')`, "value specified for generated column 'b'"},
		{`UPDATE g SET c = 'y' WHERE id = 1`, "value specified for generated column 'c'"},
		{`INSERT INTO g (id, a) VALUES (3, NULL)`, "NOT NULL constraint failed: column 'c'"},
		{`ALTER TABLE g ADD COLUMN d INTEGER AS (a + 1)`, "cannot add generated column"},
	} {
		if _, err := db.Exec(ctx, bad.sql); err == nil || !strings.Contains(err.Error(), bad.want) {
			t.Errorf("%s: %v, want %q", bad.sql, err, bad.want)
		}
	}

	// Updates recompute, in autocommit and in a transaction.
	mustExec(t, db, ctx, `UPDATE g SET a = a + 1`)
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `UPDATE g SET a = 100 WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, `SELECT * FROM g ORDER BY id`); got != "1|6|12|x12;2|100|200|x200" {
		t.Errorf("after updates: %s", got)
	}

	// A foreign key action rewrites the child row: its generated column follows.
	mustExec(t, db, ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY)`)
	mustExec(t, db, ctx, `CREATE TABLE ch (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id) ON DELETE SET NULL, orphan INTEGER AS (pid IS NULL))`)
	mustExec(t, db, ctx, `INSERT INTO p VALUES (1)`)
	mustExec(t, db, ctx, `INSERT INTO ch (id, pid) VALUES (1, 1)`)
	mustExec(t, db, ctx, `DELETE FROM p`)
	if got := rowsToStr(t, db, ctx, `SELECT * FROM ch`); got != "1|NULL|true" && got != "1|NULL|1" {
		t.Errorf("after ON DELETE SET NULL: %s", got)
	}

	schema, err := db.TableSchema("g")
	if err != nil || !strings.Contains(schema, "b INTEGER GENERATED ALWAYS AS ((a * 2)) STORED") {
		t.Errorf("SHOW CREATE TABLE: %q, %v", schema, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// The definition survives a reopen.
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `INSERT INTO g (id, a) VALUES (3, 1)`)
	if got := rowsToStr(t, db, ctx, `SELECT * FROM g WHERE id = 3`); got != "3|1|2|x2" {
		t.Errorf("after reopen: %s", got)
	}
}
