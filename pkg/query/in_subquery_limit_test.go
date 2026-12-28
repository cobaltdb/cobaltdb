package query

import (
	"strings"
	"testing"
)

// TestInSubqueryLimitRefused pins MySQL's 1235 for a LIMIT in an
// IN/ALL/ANY/SOME subquery's own query expression (set operation
// branches, WITH and parenthesized queries included), while a derived
// table's LIMIT and EXISTS are accepted, and IN ((SELECT ...)) is an IN
// subquery.
func TestInSubqueryLimitRefused(t *testing.T) {
	refused := []string{
		"SELECT 1 IN (SELECT x FROM t LIMIT 1)",
		"SELECT 1 IN (SELECT x FROM t UNION SELECT 3 LIMIT 1)",
		"SELECT 1 IN (SELECT x FROM t UNION (SELECT 3 LIMIT 1))",
		"SELECT 1 IN ((SELECT x FROM t LIMIT 1))",
		"SELECT 1 = ANY (SELECT x FROM t LIMIT 1)",
		"SELECT 1 > ALL (TABLE t LIMIT 1)",
		"SELECT (1, 1) IN (SELECT x, x FROM t LIMIT 1)",
		"SELECT 1 IN (WITH c AS (SELECT 1 a) SELECT a FROM c LIMIT 1)",
		"DELETE FROM t WHERE x IN (SELECT 1 LIMIT 1)",
	}
	for _, q := range refused {
		_, err := Parse(q)
		if err == nil || !strings.Contains(err.Error(), "LIMIT & IN/ALL/ANY/SOME subquery") {
			t.Errorf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		"SELECT 1 IN (SELECT * FROM (SELECT x FROM t LIMIT 1) d)",
		"SELECT EXISTS (SELECT x FROM t LIMIT 1)",
		"SELECT 1 IN (SELECT x FROM t ORDER BY x)",
		"SELECT (SELECT x FROM t LIMIT 1)",
	} {
		if _, err := Parse(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	stmt, err := Parse("SELECT 1 IN ((SELECT x FROM t))")
	if err != nil {
		t.Fatal(err)
	}
	if in, ok := stmt.(*SelectStmt).Columns[0].(*InExpr); !ok || in.Subquery == nil {
		t.Errorf("IN ((SELECT ...)) is not an IN subquery: %#v", stmt.(*SelectStmt).Columns[0])
	}
}
