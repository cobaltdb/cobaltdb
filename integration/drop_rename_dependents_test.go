package integration

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/security"
)

// DROP TABLE left the table's triggers in the catalog, and the next open
// failed with "trigger ... references missing table or view", so the
// database could not be opened at all. RENAME TABLE left triggers under the
// old name (they stopped firing; reopening failed the same way) and left
// row-level security under it too, so after a rename every user saw every
// row.
func TestDropAndRenameCarryTriggersAndRLS(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dr.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE lg (msg TEXT)")
	mustExec(t, db, ctx, "CREATE TABLE gone (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TRIGGER gone_ad AFTER DELETE ON gone FOR EACH ROW INSERT INTO lg VALUES ('x')")
	mustExec(t, db, ctx, "CREATE VIEW gv AS SELECT id FROM gone")
	mustExec(t, db, ctx, "DROP TABLE gone")

	mustExec(t, db, ctx, "CREATE TABLE pa (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TRIGGER pa_ai AFTER INSERT ON pa FOR EACH ROW INSERT INTO lg VALUES (CONCAT('ins ', NEW.id))")
	mustExec(t, db, ctx, "RENAME TABLE pa TO pb")
	mustExec(t, db, ctx, "INSERT INTO pb VALUES (1)")
	mustExec(t, db, ctx, "ALTER TABLE pb RENAME TO pc")
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "RENAME TABLE pc TO pd")
	mustExec(t, db, ctx, "ROLLBACK")
	mustExec(t, db, ctx, "INSERT INTO pc VALUES (2)")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatalf("reopen after DROP/RENAME of tables with triggers: %v", err)
	}
	defer db.Close()
	mustExec(t, db, ctx, "INSERT INTO pc VALUES (3)")
	if got := rowsToStr(t, db, ctx, "SELECT msg FROM lg"); got != "ins 1;ins 2;ins 3" {
		t.Errorf("trigger after renames: %q, want ins 1;ins 2;ins 3", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT TRIGGER_NAME, EVENT_OBJECT_TABLE FROM information_schema.TRIGGERS"); got != "pa_ai|pc" {
		t.Errorf("triggers: %q, want pa_ai|pc", got)
	}
	// A dropped table's trigger name is free again.
	mustExec(t, db, ctx, "CREATE TABLE gone (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TRIGGER gone_ad AFTER DELETE ON gone FOR EACH ROW INSERT INTO lg VALUES ('y')")
}

func TestRenameTableKeepsRowLevelSecurity(t *testing.T) {
	db, aliceCtx := setupRLSDocs(t)
	defer db.Close()
	want := "a-one,a-two"
	if got := strings.Join(queryTitles(t, db, aliceCtx, "SELECT title FROM docs ORDER BY id"), ","); got != want {
		t.Fatalf("before rename: %s", got)
	}
	mustExec(t, db, aliceCtx, "RENAME TABLE docs TO docs2")
	if got := strings.Join(queryTitles(t, db, aliceCtx, "SELECT title FROM docs2 ORDER BY id"), ","); got != want {
		t.Errorf("after RENAME TABLE alice sees %s, want %s", got, want)
	}
	mustExec(t, db, aliceCtx, "BEGIN")
	mustExec(t, db, aliceCtx, "ALTER TABLE docs2 RENAME TO docs3")
	mustExec(t, db, aliceCtx, "ROLLBACK")
	if got := strings.Join(queryTitles(t, db, aliceCtx, "SELECT title FROM docs2 ORDER BY id"), ","); got != want {
		t.Errorf("after a rolled-back rename alice sees %s, want %s", got, want)
	}
	bobCtx := context.WithValue(context.Background(), security.RLSUserKey, "bob")
	if got := strings.Join(queryTitles(t, db, bobCtx, "SELECT title FROM docs2 ORDER BY id"), ","); got != "b-one,b-two" {
		t.Errorf("bob sees %s", got)
	}
}

func TestRenameTableKeepsRowLevelSecurityAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rls.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, owner TEXT)")
	mustExec(t, db, ctx, "INSERT INTO docs VALUES (1,'a-one','alice'),(2,'b-one','bob')")
	mustExec(t, db, ctx, "ALTER TABLE docs ENABLE ROW LEVEL SECURITY")
	mustExec(t, db, ctx, "CREATE POLICY docs_sel ON docs FOR SELECT USING (owner = CURRENT_USER)")
	mustExec(t, db, ctx, "RENAME TABLE docs TO docs2")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	aliceCtx := context.WithValue(ctx, security.RLSUserKey, "alice")
	if got := strings.Join(queryTitles(t, db, aliceCtx, "SELECT title FROM docs2 ORDER BY id"), ","); got != "a-one" {
		t.Errorf("after rename and reopen alice sees %s, want a-one", got)
	}
}

// RENAME TABLE of a partitioned table left the partitions' trees under the
// old name: the renamed table read as empty and INSERT failed with
// "partition tree ... not found" until the database was reopened.
func TestRenamePartitionedTable(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "pt.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE pt (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))")
		mustExec(t, db, ctx, "INSERT INTO pt VALUES (1, 1), (50, 2)")
		mustExec(t, db, ctx, "RENAME TABLE pt TO pt2")
		if got := rowsToStr(t, db, ctx, "SELECT id, v FROM pt2 ORDER BY id"); got != "1|1;50|2" {
			t.Errorf("%s: renamed partitioned table reads %q", path, got)
		}
		mustExec(t, db, ctx, "INSERT INTO pt2 VALUES (5, 3), (60, 4)")
		mustExec(t, db, ctx, "BEGIN")
		mustExec(t, db, ctx, "RENAME TABLE pt2 TO pt3")
		mustExec(t, db, ctx, "INSERT INTO pt3 VALUES (7, 5)")
		mustExec(t, db, ctx, "ROLLBACK")
		mustExec(t, db, ctx, "UPDATE pt2 SET v = v + 10 WHERE id = 60")
		mustExec(t, db, ctx, "DELETE FROM pt2 WHERE id = 1")
		if got := rowsToStr(t, db, ctx, "SELECT id, v FROM pt2 ORDER BY id"); got != "5|3;50|2;60|14" {
			t.Errorf("%s: after writes and a rolled-back rename: %q", path, got)
		}
		_ = db.Close()
	}
}

// Dropping or renaming a column that a generated column reads succeeded and
// left the expression naming a missing column: every later INSERT failed
// with "generated column 'b': column not found: a". MySQL refuses (3108).
func TestGeneratedColumnDependencyBlocksDropAndRename(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE gd (id INT PRIMARY KEY, a INT, b INT AS (a * 2) STORED, c INT)")
	for _, q := range []string{
		"ALTER TABLE gd RENAME COLUMN a TO aa",
		"ALTER TABLE gd CHANGE a a2 BIGINT",
		"ALTER TABLE gd DROP COLUMN a",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "Column 'a' has a generated column dependency") {
			t.Errorf("%s: %v, want error 3108", q, err)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO gd (id, a, c) VALUES (1, 5, 0)")
	mustExec(t, db, ctx, "ALTER TABLE gd CHANGE a a BIGINT")
	mustExec(t, db, ctx, "ALTER TABLE gd RENAME COLUMN c TO cc")
	mustExec(t, db, ctx, "ALTER TABLE gd DROP COLUMN b")
	mustExec(t, db, ctx, "ALTER TABLE gd RENAME COLUMN a TO aa")
	mustExec(t, db, ctx, "INSERT INTO gd (id, aa, cc) VALUES (2, 7, 1)")
	if got := rowsToStr(t, db, ctx, "SELECT id, aa, cc FROM gd ORDER BY id"); got != "1|5|0;2|7|1" {
		t.Errorf("rows: %q", got)
	}
}

// ALTER TABLE ... RENAME INDEX failed to parse. TRUNCATE of a table another
// table's foreign key references ran as a DELETE, which went ahead when no
// child row existed; MySQL refuses it (1701) unless FOREIGN_KEY_CHECKS=0.
func TestRenameIndexAndTruncateReferencedTable(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "ri.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE ri (id INT PRIMARY KEY, x INT, y INT, KEY ix_x (x), UNIQUE KEY uq_y (y))")
	mustExec(t, db, ctx, "INSERT INTO ri VALUES (1, 1, 1), (2, 2, 2)")
	mustExec(t, db, ctx, "ALTER TABLE ri RENAME INDEX ix_x TO ix_x2")
	mustExec(t, db, ctx, "ALTER TABLE ri RENAME KEY uq_y TO uq_y2")
	for q, want := range map[string]string{
		"ALTER TABLE ri RENAME INDEX nope TO a":      "Key 'nope' doesn't exist in table 'ri'",
		"ALTER TABLE ri RENAME INDEX ix_x2 TO uq_y2": "Duplicate key name 'uq_y2'",
		"INSERT INTO ri VALUES (3, 3, 2)":            "uq_y2",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	// The embedded API keeps DDL transactional, so ROLLBACK undoes the
	// rename (a MySQL session commits before DDL instead).
	tx, err := db.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(context.Background(), "ALTER TABLE ri RENAME INDEX uq_y2 TO uq_y3"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	const names = "SELECT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'ri' ORDER BY INDEX_NAME"
	if got := rowsToStr(t, db, ctx, names); got != "ix_x2;PRIMARY;uq_y2" {
		t.Errorf("indexes: %q", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT id FROM ri WHERE x = 2"); got != "2" {
		t.Errorf("lookup through the renamed index: %q", got)
	}
	mustExec(t, db, ctx, "ALTER TABLE ri DROP INDEX ix_x2")

	mustExec(t, db, ctx, "CREATE TABLE tp (id INT PRIMARY KEY)")
	mustExec(t, db, ctx, "CREATE TABLE tc (id INT PRIMARY KEY, p INT, CONSTRAINT fk_tc FOREIGN KEY (p) REFERENCES tp(id))")
	mustExec(t, db, ctx, "INSERT INTO tp VALUES (1)")
	if _, err := db.Exec(ctx, "TRUNCATE TABLE tp"); err == nil || !strings.Contains(err.Error(), "Cannot truncate a table referenced in a foreign key constraint (`tc`, CONSTRAINT `fk_tc`)") {
		t.Errorf("TRUNCATE of a referenced table: %v", err)
	}
	mustExec(t, db, ctx, "TRUNCATE TABLE tc")
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 0")
	mustExec(t, db, ctx, "TRUNCATE TABLE tp")
	mustExec(t, db, ctx, "SET FOREIGN_KEY_CHECKS = 1")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM tp"); got != "0" {
		t.Errorf("after TRUNCATE with checks off: %q", got)
	}
	// DROP TABLE of a missing table: MySQL's 1051 wording, still
	// ErrTableNotFound for embedded callers.
	_, err = db.Exec(ctx, "DROP TABLE nope")
	if err == nil || !strings.HasPrefix(err.Error(), "Unknown table 'nope'") || !errors.Is(err, catalog.ErrTableNotFound) {
		t.Errorf("DROP TABLE nope: %v", err)
	}
}
