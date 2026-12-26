package engine

import (
	"strings"
	"testing"
)

// ALTER TABLE and DROP INDEX ... ON a name that is no base table fail as
// MySQL 8.4's do before looking at their actions: 1146 for a missing
// table (DROP INDEX gave 1091, RENAME INDEX 1176) and 1347 for a view;
// DROP INDEX ... ON a temporary table drops its index.
func TestAlterMissingTable(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE VIEW amv AS SELECT 1 AS a")
	for q, want := range map[string]string{
		"ALTER TABLE amx DROP INDEX c":                   "table 'amx' not found",
		"ALTER TABLE amx ADD COLUMN f INT, DROP INDEX c": "table 'amx' not found",
		"ALTER TABLE amx RENAME INDEX a TO b":            "table 'amx' not found",
		"DROP INDEX c ON amx":                            "table 'amx' not found",
		"ALTER TABLE amv DROP INDEX c":                   "'amv' is not BASE TABLE",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
	execAll(t, db, ctx, "CREATE TEMPORARY TABLE amt (a INT, KEY k (a), KEY k2 (a))", "DROP INDEX k2 ON amt")
	if _, err := db.Exec(ctx, "DROP INDEX k ON amt"); err != nil {
		t.Errorf("DROP INDEX k ON amt: %v", err)
	}
}
