package engine

import (
	"strings"
	"testing"
)

// TestCreateTableColumnReferences: a PRIMARY KEY over a missing column is
// 1072, and a generated column reading itself or a generated column
// defined after it is 3107, at CREATE TABLE, ADD, MODIFY and FIRST/AFTER
// moves, as MySQL 8.4 refuses them (they were accepted).
func TestCreateTableColumnReferences(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	const order = "Generated column can refer only to generated columns defined prior to it."
	for _, c := range []struct{ setup, q, want string }{
		{"", "CREATE TABLE cr (id INT, PRIMARY KEY (nosuch))", "Key column 'nosuch' doesn't exist in table"},
		{"", "CREATE TABLE cr (id INT GENERATED ALWAYS AS (id + 1))", order},
		{"", "CREATE TABLE cr (a INT AS (b + 1), b INT AS (1))", order},
		{"CREATE TABLE cr (a INT)", "ALTER TABLE cr ADD g INT AS (g + 1)", order},
		{"CREATE TABLE cr (a INT, g INT AS (a))", "ALTER TABLE cr ADD h INT AS (g) FIRST", order},
		{"CREATE TABLE cr (a INT, g INT AS (a))", "ALTER TABLE cr MODIFY g INT AS (g + 1)", order},
		{"CREATE TABLE cr (a INT, g INT AS (a), h INT AS (g))", "ALTER TABLE cr MODIFY g INT AS (h)", order},
		{"CREATE TABLE cr (a INT, g INT AS (a), h INT AS (g))", "ALTER TABLE cr MODIFY h INT AS (g) FIRST", order},
	} {
		execAll(t, db, ctx, "DROP TABLE IF EXISTS cr")
		if c.setup != "" {
			execAll(t, db, ctx, c.setup)
		}
		if _, err := db.Exec(ctx, c.q); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %q", c.q, err, c.want)
		}
	}
	for _, q := range []string{
		"CREATE TABLE ok1 (a INT AS (b + 1), b INT)",
		"CREATE TABLE ok2 (b INT AS (1), a INT AS (b + 1))",
		"CREATE TABLE ok3 (a INT, g INT AS (a))",
		"ALTER TABLE ok3 ADD h INT AS (a + 1) FIRST",
	} {
		execAll(t, db, ctx, q)
	}
}
