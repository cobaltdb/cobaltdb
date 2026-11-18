package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestAlterModifyChecksExistingRows pins that MODIFY/CHANGE converts the
// existing values as a write to the new type would: in strict mode a value
// that does not fit fails the statement and leaves the table unchanged
// (MySQL's 1406/1264/1292/1366), and outside strict mode it stores the
// nearest value. The values used to be kept as they were, longer or larger
// than the new column allows.
func TestAlterModifyChecksExistingRows(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE s1 (id INT PRIMARY KEY, v VARCHAR(20), n INT, d DECIMAL(10,2), t TEXT)")
	mustExec(t, db, ctx, "INSERT INTO s1 VALUES (1, 'abcdefghij', 300, 12345.67, REPEAT('x', 300)), (2, 'ab', 5, 1.5, 'y')")
	for _, tc := range []struct{ sql, want string }{
		{"ALTER TABLE s1 MODIFY v VARCHAR(5)", "data truncated"}, // MySQL 8.4: 1265 within a type, 1406 across
		{"ALTER TABLE s1 MODIFY n TINYINT", "out of range"},
		{"ALTER TABLE s1 MODIFY d DECIMAL(4,1)", "out of range"},
		{"ALTER TABLE s1 MODIFY t TINYTEXT", "data too long"},
		{"ALTER TABLE s1 MODIFY v INT", "abcdefghij"},
		{"ALTER TABLE s1 CHANGE v vv DATE", "abcdefghij"},
	} {
		_, err := db.Exec(ctx, tc.sql)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), tc.want) {
			t.Errorf("%s: err = %v, want one mentioning %q", tc.sql, err, tc.want)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"strict keeps rows", "SELECT id, v, n, d, LENGTH(t) FROM s1 ORDER BY id", "1|abcdefghij|300|12345.67|300;2|ab|5|1.5|1"},
	})

	mustExec(t, db, ctx, "SET SESSION sql_mode = ''")
	mustExec(t, db, ctx, "ALTER TABLE s1 MODIFY v VARCHAR(5)")
	mustExec(t, db, ctx, "ALTER TABLE s1 MODIFY n TINYINT")
	mustExec(t, db, ctx, "ALTER TABLE s1 MODIFY d DECIMAL(4,1)")
	mustExec(t, db, ctx, "ALTER TABLE s1 MODIFY t TINYTEXT")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"lenient nearest values", "SELECT id, v, n, d, LENGTH(t) FROM s1 ORDER BY id", "1|abcde|127|999.9|255;2|ab|5|1.5|1"},
	})
	mustExec(t, db, ctx, "ALTER TABLE s1 MODIFY v INT")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"lenient text to int", "SELECT id, v FROM s1 ORDER BY id", "1|0;2|0"},
	})
}

// TestTextAndBlobByteLimits pins the byte capacity of TINYTEXT (255), TEXT
// (65,535), TEXT(n), TINYBLOB and VARBINARY(n): a longer value fails in
// strict mode (1406) and is cut outside it, keeping whole characters.
func TestTextAndBlobByteLimits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE tl (id INT PRIMARY KEY, a TINYTEXT, b TEXT, c TINYBLOB, d VARBINARY(4), e TEXT(10), f TINYTEXT)")
	for _, sql := range []string{
		"INSERT INTO tl (id, a) VALUES (1, REPEAT('x', 256))",
		"INSERT INTO tl (id, b) VALUES (3, REPEAT('x', 65536))",
		"INSERT INTO tl (id, c) VALUES (4, REPEAT('x', 256))",
		"INSERT INTO tl (id, d) VALUES (5, 'abcde')",
		"INSERT INTO tl (id, e) VALUES (6, REPEAT('x', 256))",
		"INSERT INTO tl (id, f) VALUES (7, REPEAT('ü', 128))",
	} {
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(strings.ToLower(err.Error()), "data too long") {
			t.Errorf("%s: err = %v, want data too long", sql, err)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO tl (id, a) VALUES (2, REPEAT('x', 255))")
	mustExec(t, db, ctx, "INSERT INTO tl (id, f) VALUES (8, REPEAT('ü', 127))")
	mustExec(t, db, ctx, "SET SESSION sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO tl (id, a, d, f) VALUES (9, REPEAT('y', 300), 'abcdef', REPEAT('ü', 200))")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"limits", "SELECT id, LENGTH(a), HEX(d), LENGTH(f), CHAR_LENGTH(f) FROM tl ORDER BY id",
			"2|255|NULL|NULL|NULL;8|NULL|NULL|254|127;9|255|61626364|254|127"},
	})
}

// TestAlterTableIsAtomicInMemory pins that a failing ALTER TABLE leaves
// the table as it was on a database without a WAL too: the actions before
// the failing one, and the rename half of a CHANGE, are undone.
func TestAlterTableIsAtomicInMemory(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE at1 (id INT PRIMARY KEY, v VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO at1 VALUES (1, 'abcdefghij')")
	for _, sql := range []string{
		"ALTER TABLE at1 ADD COLUMN x INT, ADD INDEX iv (v), MODIFY v VARCHAR(3)",
		"ALTER TABLE at1 CHANGE v vv DATE",
		"ALTER TABLE at1 ADD COLUMN y INT, DROP COLUMN nosuch",
	} {
		if _, err := db.Exec(ctx, sql); err == nil {
			t.Fatalf("%s: expected an error", sql)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"columns unchanged", "SELECT GROUP_CONCAT(COLUMN_NAME ORDER BY ORDINAL_POSITION) FROM information_schema.COLUMNS WHERE TABLE_NAME = 'at1'", "id,v"},
		{"no index added", "SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_NAME = 'at1' AND INDEX_NAME = 'iv'", "0"},
		{"row unchanged", "SELECT id, v FROM at1", "1|abcdefghij"},
	})
	mustExec(t, db, ctx, "ALTER TABLE at1 ADD COLUMN x INT, ADD INDEX iv (v)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"later ALTER works", "SELECT id, v, x FROM at1 WHERE v = 'abcdefghij'", "1|abcdefghij|NULL"},
	})
}
