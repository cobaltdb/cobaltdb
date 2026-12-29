package engine

import (
	"strings"
	"testing"
)

// PREPARE refuses what MySQL's prepared statement protocol does not take
// (1295) and empty text (1065), resolves CALL's procedure, and EXECUTE
// checks LIMIT/OFFSET parameters as MySQL does.
func TestPreparedSQLRefusals(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE t1 (a INT)", "INSERT INTO t1 VALUES (1), (2), (3)")
	for stmt, want := range map[string]string{
		"PREPARE s FROM 'START TRANSACTION'":             "not supported in the prepared statement protocol",
		"PREPARE s FROM 'SAVEPOINT a'":                   "not supported in the prepared statement protocol",
		"PREPARE s FROM 'ROLLBACK TO a'":                 "not supported in the prepared statement protocol",
		"PREPARE s FROM 'LOCK TABLES t1 READ'":           "not supported in the prepared statement protocol",
		"PREPARE s FROM 'SHOW WARNINGS'":                 "not supported in the prepared statement protocol",
		"PREPARE s FROM 'CHECK TABLE t1'":                "not supported in the prepared statement protocol",
		"PREPARE s FROM 'CREATE PROCEDURE p() SELECT 1'": "not supported in the prepared statement protocol",
		"PREPARE s FROM 'DEALLOCATE PREPARE s'":          "not supported in the prepared statement protocol",
		"PREPARE s FROM 'UNLOCK INSTANCE'":               "not supported in the prepared statement protocol",
		"PREPARE s FROM ''":                              "Query was empty",
		"PREPARE s FROM 'CALL nope()'":                   "procedure nope not found",
	} {
		if _, err := db.Exec(ctx, stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", stmt, err, want)
		}
	}
	execAll(t, db, ctx, "PREPARE c FROM 'COMMIT'", "PREPARE f FROM 'FLUSH TABLES WITH READ LOCK'", "PREPARE an FROM 'ANALYZE TABLE t1'",
		"PREPARE l FROM 'SELECT a FROM t1 ORDER BY a LIMIT ?'")
	for set, want := range map[string]string{
		"SET @n = 'x'": "Incorrect arguments to EXECUTE",
		"SET @n = '2'": "Incorrect arguments to EXECUTE",
		"SET @n = 1.5": "Incorrect arguments to EXECUTE",
		"SET @n = -1":  "unsigned integer value is out of range in 'EXECUTE'",
	} {
		execAll(t, db, ctx, set)
		if _, err := db.Query(ctx, "EXECUTE l USING @n"); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", set, err, want)
		}
	}
	execAll(t, db, ctx, "SET @n = 2")
	if got := queryRowsText(t, db, ctx, "EXECUTE l USING @n"); got != "1 2" {
		t.Errorf("LIMIT 2: %q", got)
	}
	execAll(t, db, ctx, "SET @n = NULL")
	if got := queryRowsText(t, db, ctx, "EXECUTE l USING @n"); got != "" {
		t.Errorf("LIMIT NULL: %q", got)
	}
}
