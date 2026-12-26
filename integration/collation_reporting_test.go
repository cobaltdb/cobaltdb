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
		{"column collation", `SELECT COLLATION_NAME FROM information_schema.columns WHERE TABLE_NAME = 'u' AND COLUMN_NAME = 'email'`, "utf8mb4_0900_ai_ci"},
		{"table collation", `SELECT TABLE_COLLATION FROM information_schema.tables WHERE TABLE_NAME = 'u'`, "utf8mb4_0900_ai_ci"},
		{"default collation", `SELECT DEFAULT_COLLATE_NAME FROM information_schema.character_sets WHERE CHARACTER_SET_NAME = 'utf8mb4'`, "utf8mb4_0900_ai_ci"},
		{"session collation", `SELECT @@collation_connection, COLLATION('x')`, "utf8mb4_0900_ai_ci|utf8mb4_0900_ai_ci"},
	})
	if got := rowsToStr(t, db, ctx, `SHOW CREATE TABLE u`); !strings.Contains(got, "COLLATE=utf8mb4_0900_ai_ci") {
		t.Errorf("SHOW CREATE TABLE: %s", got)
	}
}

// SQLAlchemy's MySQL inspector qualifies information_schema columns fully
// (information_schema.columns.table_name), which failed to parse
// ("expected IDENTIFIER, got columns").
func TestInformationSchemaThreePartColumns(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, `CREATE TABLE sa (id INT PRIMARY KEY, name TEXT)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"columns", `SELECT information_schema.columns.column_name FROM information_schema.columns
			WHERE information_schema.columns.table_name = 'sa' AND lower(information_schema.columns.column_name) IN ('id', 'name')
			ORDER BY information_schema.columns.ordinal_position`, "id;name"},
		{"tables", `SELECT information_schema.tables.table_name FROM information_schema.tables WHERE information_schema.tables.table_name = 'sa'`, "sa"},
	})
}
