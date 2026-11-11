package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestColumnNameValidation pins MySQL's column name rules: names are
// case-insensitive, so two columns named alike are 1060 in CREATE TABLE,
// CREATE TABLE ... SELECT (declared or selected) and ADD COLUMN; a name
// that is empty or ends with a space is 1166; and an AUTO_INCREMENT
// column takes no DEFAULT (1067). The duplicates used to be created, one
// column shadowing the other.
func TestColumnNameValidation(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1), (2)")
	for _, tc := range []struct{ sql, want string }{
		{"CREATE TABLE t4 (a INT, A INT)", "already exists"},
		{"CREATE TABLE t2 (a INT, a FLOAT) SELECT * FROM t1", "already exists"},
		{"CREATE TABLE t3 SELECT a, a FROM t1", "already exists"},
		{"CREATE TABLE t3 SELECT a AS b, a + 1 AS B FROM t1", "already exists"},
		{"ALTER TABLE t1 ADD COLUMN A INT", "already exists"},
		{"CREATE TABLE t5 (`a ` INT)", "Incorrect column name 'a '"},
		{"CREATE TABLE t5 (`` INT)", "Incorrect column name ''"},
		{"ALTER TABLE t1 ADD COLUMN `b ` INT", "Incorrect column name 'b '"},
		{"CREATE TABLE t5 (a INT DEFAULT 100 AUTO_INCREMENT PRIMARY KEY)", "Invalid default value for 'a'"},
	} {
		if _, err := db.Exec(ctx, tc.sql); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.sql, err, tc.want)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"no tables created", "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_NAME IN ('t2', 't3', 't4', 't5')", "0"},
		{"t1 unchanged", "SELECT GROUP_CONCAT(COLUMN_NAME) FROM information_schema.COLUMNS WHERE TABLE_NAME = 't1'", "a"},
		{"warning_count", "SELECT @@warning_count, @@error_count", "0|0"},
	})
}
