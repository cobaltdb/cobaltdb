package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterColumnDropDefault pins MySQL's ALTER COLUMN ... DROP DEFAULT on
// a nullable column: the column has no default at all, so an INSERT that
// leaves it out fails with 1364 (non-strict: NULL and the warning) and
// SHOW CREATE TABLE writes no DEFAULT NULL. It stored NULL silently.
// The state survives a reopen, and SET DEFAULT restores a default.
func TestAlterColumnDropDefault(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dd.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dd (id INT PRIMARY KEY, a INT, b INT DEFAULT 5)")
	mustExec(t, db, ctx, "ALTER TABLE dd ALTER COLUMN a DROP DEFAULT, ALTER COLUMN b DROP DEFAULT")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(ctx, "INSERT INTO dd (id, b) VALUES (1, 1)"); err == nil || !strings.Contains(err.Error(), "Field 'a' doesn't have a default value") {
		t.Errorf("omitted a: err = %v", err)
	}
	mustExec(t, db, ctx, "INSERT INTO dd (id, a, b) VALUES (2, 7, 8)")
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE dd")
	if !strings.Contains(show, "`a` int,") || !strings.Contains(show, "`b` int,") {
		t.Errorf("SHOW CREATE TABLE = %s", show)
	}
	// Non-strict: NULL with the warning.
	sctx := engine.WithSession(ctx, engine.NewSession())
	mustExec(t, db, sctx, "SET sql_mode = ''")
	mustExec(t, db, sctx, "INSERT INTO dd (id) VALUES (3)")
	if got := rowsToStr(t, db, sctx, "SHOW WARNINGS"); !strings.Contains(got, "Field 'a' doesn't have a default value") || !strings.Contains(got, "Field 'b' doesn't have a default value") {
		t.Errorf("warnings = %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, a, b FROM dd ORDER BY id"); got != "2|7|8;3|NULL|NULL" {
		t.Errorf("rows = %s", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE dd ALTER COLUMN a SET DEFAULT 4")
	mustExec(t, db, ctx, "INSERT INTO dd (id, b) VALUES (4, 0)")
	if got := rowsToStr(t, db, ctx, "SELECT a FROM dd WHERE id = 4"); got != "4" {
		t.Errorf("after SET DEFAULT: %s", got)
	}
}

// TestEnumSetArithmeticIsDouble pins MySQL's DOUBLE type for arithmetic
// and SUM over ENUM/SET columns (e + 0 was BIGINT).
func TestEnumSetArithmeticIsDouble(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE es (e ENUM('x','y'), st SET('a','b'))")
	mustExec(t, db, ctx, "INSERT INTO es VALUES ('y', 'a,b')")
	rows, err := db.Query(ctx, "SELECT e + 0, st + 0, e * 2, SUM(e) FROM es")
	if err != nil {
		t.Fatal(err)
	}
	hints := rows.ColumnTypeHints()
	rows.Close()
	if got := strings.Join(hints, ","); got != "DOUBLE,DOUBLE,DOUBLE,DOUBLE" {
		t.Errorf("hints %s", got)
	}
}
