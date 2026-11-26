package integration

import (
	"strings"
	"testing"
)

// The main query of a WITH statement names its expression columns after
// their text, as a plain SELECT does and MySQL 8.4 does: WITH c AS (...)
// SELECT a * 3, MAX(a) FROM c has columns "a * 3" and "MAX(a)" (they were
// "expr", "MAX()" and, after a recursive CTE, "col0").
func TestCTEMainQueryColumnNames(t *testing.T) {
	db, ctx := p2db(t)
	for sql, want := range map[string]string{
		"WITH c AS (SELECT 1 a) SELECT a * 3, MAX(a), COUNT(*) FROM c":                                                            "a * 3,MAX(a),COUNT(*)",
		"WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n * 2, COUNT(*) FROM r GROUP BY n * 2": "n * 2,COUNT(*)",
		"WITH c AS (SELECT 1 a) SELECT a AS x, a + 1 y, a FROM c":                                                                 "x,y,a",
	} {
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		got := strings.Join(rows.Columns(), ",")
		_ = rows.Close()
		if got != want {
			t.Errorf("%s: columns %q, want %q", sql, got, want)
		}
	}
}
