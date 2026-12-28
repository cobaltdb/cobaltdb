package engine

import (
	"context"
	"testing"
)

// ABS/ROUND/TRUNCATE/CEIL/FLOOR of an UNSIGNED column, MOD and DIV of
// INT-sized unsigned operands, and a set operation of a BIGINT UNSIGNED
// column with a signed integer literal are typed as MySQL 8.4's CREATE
// TABLE ... AS SELECT types them (the functions were text, the union
// bigint, which cannot hold values past 2^63).
func TestCTASUnsignedFunctionTypes(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	execAll(t, db, ctx, "CREATE TABLE r9 (u TINYINT UNSIGNED, i INT, b BIGINT UNSIGNED, w INT UNSIGNED)")
	for expr, want := range map[string]string{
		"SELECT ABS(u) AS c FROM r9":              "int unsigned",
		"SELECT ABS(b) AS c FROM r9":              "bigint unsigned",
		"SELECT CEIL(u) AS c FROM r9":             "bigint unsigned",
		"SELECT ROUND(u, 1) AS c FROM r9":         "bigint unsigned",
		"SELECT TRUNCATE(w, 2) AS c FROM r9":      "bigint unsigned",
		"SELECT MOD(u, 3) AS c FROM r9":           "int unsigned",
		"SELECT u % 3 AS c FROM r9":               "int unsigned",
		"SELECT u DIV 2 AS c FROM r9":             "int unsigned",
		"SELECT MOD(b, 3) AS c FROM r9":           "bigint unsigned",
		"SELECT b AS c FROM r9 UNION SELECT 1":    "decimal(20,0)",
		"SELECT 1 AS c UNION SELECT b FROM r9":    "decimal(20,0)",
		"SELECT w AS c FROM r9 UNION SELECT 1":    "bigint",
		"SELECT b AS c FROM r9 UNION SELECT NULL": "bigint unsigned",
	} {
		execAll(t, db, ctx, "DROP TABLE IF EXISTS tt9", "CREATE TABLE tt9 AS "+expr)
		if got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tt9'"); got != want {
			t.Errorf("%s: %q, want %q", expr, got, want)
		}
	}
}
