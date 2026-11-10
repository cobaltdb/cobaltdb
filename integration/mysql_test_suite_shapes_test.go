package integration

import (
	"strings"
	"testing"
)

// Shapes from MySQL's own test suite (mysql-test/t/func_like, func_if,
// func_misc, case, func_regexp) that failed or differed; expected values
// are MySQL 8.4's.
func TestMySQLTestSuiteShapes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	// A generated column with LIKE ... ESCAPE was refused (its stored
	// text did not parse back).
	mustExec(t, db, ctx, "CREATE TABLE t (x VARCHAR(10), gc INTEGER GENERATED ALWAYS AS (x LIKE 'abba' ESCAPE 'b'), CHECK (x NOT LIKE '%z!%' ESCAPE '!'))")
	mustExec(t, db, ctx, "INSERT t (x) VALUES ('abba'), ('aba'), ('abbbba')") // INSERT without INTO
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"generated like escape", "SELECT x, gc FROM t ORDER BY x", "aba|1;abba|0;abbbba|0"},
		{"multibyte escape", "SELECT 'andre%' LIKE 'andreй%' ESCAPE 'й'", "true"},
		{"inet_aton", "SELECT INET_ATON('127'), INET_ATON('127.1'), INET_ATON('0.1.255'), INET_ATON('122.226.'), INET_ATON('1.2.3.4.5')", "127|2130706433|65791|NULL|NULL"},
		{"binary null", "SELECT BINARY NULL, NULL REGEXP BINARY NULL", "NULL|NULL"},
	})
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE t")
	if !strings.Contains(show, "GENERATED ALWAYS AS ((`x` like _utf8mb4'abba' escape _utf8mb4'b')) VIRTUAL") {
		t.Errorf("SHOW CREATE TABLE: %s", show)
	}

	mustExec(t, db, ctx, "CREATE VIEW v0 AS SELECT 1")
	mustExec(t, db, ctx, "CREATE VIEW v1 AS SELECT 2")
	if _, err := db.Exec(ctx, "DROP VIEW v0, v1, nosuch"); err == nil {
		t.Fatal("DROP VIEW of a missing view succeeded")
	}
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_NAME IN ('v0', 'v1')"); got != "2" {
		t.Fatalf("a failed DROP VIEW list dropped views: %s", got)
	}
	mustExec(t, db, ctx, "DROP VIEW IF EXISTS v0, v1, nosuch")
	if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM information_schema.VIEWS WHERE TABLE_NAME IN ('v0', 'v1')"); got != "0" {
		t.Fatalf("DROP VIEW IF EXISTS list: %s", got)
	}

	// IF and CASE keep their branches' collation for ORDER BY.
	mustExec(t, db, ctx, "CREATE TABLE c (st VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, u INT)")
	mustExec(t, db, ctx, "INSERT INTO c VALUES ('a',1),('A',2),('BBB',3),('aa',4)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"if collation", "SELECT IF(u > 0, st, st) s FROM c ORDER BY s, u", "a;A;aa;BBB"},
		{"case collation", "SELECT CASE WHEN u > 0 THEN st ELSE st END s FROM c ORDER BY s, u", "a;A;aa;BBB"},
	})
}
