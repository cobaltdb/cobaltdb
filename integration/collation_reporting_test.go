package integration

import (
	"strings"
	"testing"
)

// String comparisons are binary (case-sensitive) whatever collation a
// column declares, but information_schema, SHOW CREATE TABLE and
// @@collation_* claimed MySQL's case-insensitive utf8mb4_general_ci, so
// tools and a dump loaded into MySQL assumed the wrong semantics. They
// report utf8mb4_bin.
func TestCollationIsReportedAsBinary(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE u (id INT PRIMARY KEY, email VARCHAR(50) UNIQUE)`)
	mustExec(t, db, ctx, `INSERT INTO u VALUES (1, 'a@x.org'), (2, 'A@X.ORG')`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"binary comparison", `SELECT 'abc' = 'ABC', 'a' < 'B'`, "false|false"},
		{"case-sensitive lookup", `SELECT id FROM u WHERE email = 'A@x.org'`, ""},
		{"column collation", `SELECT COLLATION_NAME FROM information_schema.columns WHERE TABLE_NAME = 'u' AND COLUMN_NAME = 'email'`, "utf8mb4_bin"},
		{"table collation", `SELECT TABLE_COLLATION FROM information_schema.tables WHERE TABLE_NAME = 'u'`, "utf8mb4_bin"},
		{"default collation", `SELECT DEFAULT_COLLATE_NAME FROM information_schema.character_sets WHERE CHARACTER_SET_NAME = 'utf8mb4'`, "utf8mb4_bin"},
		{"session collation", `SELECT @@collation_connection, COLLATION('x')`, "utf8mb4_bin|utf8mb4_bin"},
	})
	if got := rowsToStr(t, db, ctx, `SHOW CREATE TABLE u`); !strings.Contains(got, "COLLATE=utf8mb4_bin") {
		t.Errorf("SHOW CREATE TABLE: %s", got)
	}
}
