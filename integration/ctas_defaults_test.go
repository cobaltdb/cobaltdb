package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTASCopiesColumnDefaults pins MySQL 8.4's CREATE TABLE ... SELECT:
// a column read from a base table keeps its DEFAULT and ON UPDATE
// (literal, CURRENT_TIMESTAMP, expression) and an AUTO_INCREMENT column
// becomes NOT NULL DEFAULT 0. Every default was lost, so an INSERT into
// the copy that relied on one failed with 1364.
func TestCTASCopiesColumnDefaults(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE c1 (id INT PRIMARY KEY AUTO_INCREMENT, n VARCHAR(20) NOT NULL DEFAULT 'n/a', b INT NOT NULL, x INT DEFAULT 5, ts TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP, e ENUM('a','b') NOT NULL DEFAULT 'b', g INT DEFAULT (b + 1))")
	mustExec(t, db, ctx, "CREATE TABLE c2 AS SELECT id, n, b, x, ts, e, g, n AS n2 FROM c1")
	mustExec(t, db, ctx, "INSERT INTO c2 (b) VALUES (7)")
	if got := rowsToStr(t, db, ctx, "SELECT id, n, b, x, ts IS NOT NULL, e, g, n2 FROM c2"); got != "0|n/a|7|5|true|b|8|n/a" {
		t.Fatalf("row = %s", got)
	}
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE c2")
	for _, want := range []string{"`id` int NOT NULL DEFAULT '0'", "DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP", "`g` int DEFAULT ((`b` + 1))"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, show)
		}
	}
	// An expression default naming a column the query leaves out is not copied.
	mustExec(t, db, ctx, "CREATE TABLE c3 AS SELECT g FROM c1")
	mustExec(t, db, ctx, "INSERT INTO c3 () VALUES ()")
	if got := rowsToStr(t, db, ctx, "SELECT g FROM c3"); got != "NULL" {
		t.Errorf("c3.g = %s", got)
	}
}

// TestExpressionDefaultReadsRow pins MySQL 8.4's results: an expression
// default naming other columns, DEFAULT (b + 1), reads the inserted row's
// values (it read the name as the string 'b'), on every INSERT form and in
// the ADD COLUMN backfill (which failed with "Unknown column").
func TestExpressionDefaultReadsRow(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE g1 (id INT PRIMARY KEY AUTO_INCREMENT, b INT NOT NULL, g INT DEFAULT (b + 1), h VARCHAR(20) DEFAULT (CONCAT('x', b)))")
	for _, q := range []string{
		"INSERT INTO g1 (b) VALUES (7)",
		"INSERT INTO g1 (h, b) VALUES ('z', 3)",
		"INSERT INTO g1 SET b = 10",
		"INSERT INTO g1 (b) SELECT 20",
		"INSERT INTO g1 (b, g) VALUES (30, DEFAULT)",
	} {
		mustExec(t, db, ctx, q)
	}
	if got := rowsToStr(t, db, ctx, "SELECT b, g, h FROM g1 ORDER BY id"); got != "7|8|x7;3|4|z;10|11|x10;20|21|x20;30|31|x30" {
		t.Fatalf("rows = %s", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE g1 ADD COLUMN d INT DEFAULT (b * 2)")
	if got := rowsToStr(t, db, ctx, "SELECT d FROM g1 ORDER BY id"); got != "14;6;20;40;60" {
		t.Fatalf("backfill = %s", got)
	}
}
