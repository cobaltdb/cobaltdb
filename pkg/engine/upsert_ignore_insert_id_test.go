package engine

import (
	"strings"
	"testing"
)

// A multi-row INSERT ... ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)
// that also inserts rows leaves LAST_INSERT_ID() at the first generated
// id, and INSERT IGNORE ... ON DUPLICATE KEY UPDATE whose update meets a
// duplicate skips it with warning 1062 counted as a duplicate, as in
// MySQL.
func TestUpsertInsertIDAndIgnoredUpdate(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE od1 (id INT AUTO_INCREMENT PRIMARY KEY, u VARCHAR(5) UNIQUE, n INT DEFAULT 0)",
		"INSERT INTO od1 (u) VALUES ('a'), ('b')",
		"INSERT INTO od1 (u) VALUES ('c'), ('a'), ('d') ON DUPLICATE KEY UPDATE n = n + 1, id = LAST_INSERT_ID(id)",
	)
	if got := queryRowsText(t, db, ctx, "SELECT LAST_INSERT_ID(), (SELECT id FROM od1 WHERE u = 'c')"); got != "3,3" {
		t.Errorf("LAST_INSERT_ID() = %s, want 3,3", got)
	}
	res, err := db.Exec(ctx, "INSERT IGNORE INTO od1 (u) VALUES ('a'), ('e') ON DUPLICATE KEY UPDATE u = 'c'")
	if err != nil {
		t.Fatal(err)
	}
	if records, dups, ok := res.RecordsInfo(); !ok || records != 2 || dups != 1 {
		t.Errorf("records info = %d, %d, %v; want 2, 1", records, dups, ok)
	}
	if w := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(w, "Duplicate entry 'c'") {
		t.Errorf("warnings = %q, want the 1062 warning", w)
	}
	if got := queryRowsText(t, db, ctx, "SELECT u FROM od1 ORDER BY id"); got != "a b c d e" {
		t.Errorf("rows = %s", got)
	}
}

// Generated CHECK names of a temporary table use its given name, and
// CREATE TABLE ... SELECT NULL makes a VARBINARY(0) column, as in MySQL.
func TestTemporaryCheckNamesAndCTASNull(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TEMPORARY TABLE tc6 (a INT, CHECK (a > 0))",
		"ALTER TABLE tc6 ADD CHECK (a < 9)",
		"CREATE TABLE src (a INT, CHECK (a > 1))",
		"CREATE TEMPORARY TABLE tl LIKE src",
		"CREATE TABLE cn AS SELECT 1 AS a, NULL AS z",
	)
	if got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE tc6"); !strings.Contains(got, "`tc6_chk_1`") || !strings.Contains(got, "`tc6_chk_2`") || strings.Contains(got, "__tmp") {
		t.Errorf("SHOW CREATE TABLE tc6 = %s", got)
	}
	if got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE tl"); !strings.Contains(got, "`tl_chk_1`") {
		t.Errorf("SHOW CREATE TABLE tl = %s", got)
	}
	if _, err := db.Exec(ctx, "INSERT INTO tc6 VALUES (10)"); err == nil || !strings.Contains(err.Error(), "tc6_chk_2") || strings.Contains(err.Error(), "__tmp") {
		t.Errorf("INSERT error = %v, want tc6_chk_2", err)
	}
	if got := queryRowsText(t, db, ctx, "SHOW CREATE TABLE cn"); !strings.Contains(got, "`z` varbinary(0) DEFAULT NULL") {
		t.Errorf("SHOW CREATE TABLE cn = %s", got)
	}
}
