package query

import "testing"

// MySQL's grammar takes ORDER BY, LIMIT and OFFSET only after the last
// branch of a set operation (1064 otherwise; a branch that needs them is
// parenthesized). A branch's LIMIT was accepted and applied.
func TestSetOpBranchLimitRefused(t *testing.T) {
	for _, sql := range []string{
		"SELECT a FROM t LIMIT 1 UNION SELECT 3",
		"SELECT a FROM t LIMIT 1 OFFSET 1 UNION ALL SELECT 3",
		"SELECT a FROM t LIMIT 1 INTERSECT SELECT 1",
		"SELECT a FROM t LIMIT 1 EXCEPT SELECT 1",
		"SELECT a FROM t UNION SELECT a FROM t LIMIT 1 UNION SELECT 4",
		"(SELECT a FROM t) LIMIT 1 UNION SELECT 3",
		"TABLE t LIMIT 1 UNION SELECT 3",
		"SELECT * FROM (SELECT a FROM t LIMIT 1 UNION SELECT 3) d",
		"SELECT a FROM t WHERE a IN (SELECT a FROM t LIMIT 1 UNION SELECT 2)",
	} {
		if _, err := Parse(sql); err == nil {
			t.Errorf("%s: parsed, want a syntax error", sql)
		}
	}
	for _, sql := range []string{
		"SELECT a FROM t UNION SELECT 3 LIMIT 1",
		"(SELECT a FROM t LIMIT 1) UNION SELECT 3",
		"SELECT a FROM t UNION (SELECT 3 LIMIT 1) UNION SELECT 4",
		"SELECT a FROM t UNION ALL SELECT 3 ORDER BY a LIMIT 1 OFFSET 1",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

// CREATE TABLE ... AS takes a parenthesized query, which may start a set
// operation, as MySQL does (it was 1064).
func TestCTASParenthesizedQuery(t *testing.T) {
	for _, sql := range []string{
		"CREATE TABLE x AS (SELECT 1 AS a)",
		"CREATE TABLE x AS (SELECT 1 AS a) UNION SELECT 2",
		"CREATE TABLE x AS (SELECT 1 AS a ORDER BY a LIMIT 2) UNION ALL (SELECT 2)",
		"CREATE TABLE x AS ((SELECT 1 AS a) UNION SELECT 2)",
		"CREATE TABLE x (a INT, b INT) AS (SELECT 1 AS a) UNION SELECT 2",
		"CREATE TABLE x AS (SELECT 3 AS a) LIMIT 1",
	} {
		stmt, err := Parse(sql)
		if err != nil {
			t.Errorf("%s: %v", sql, err)
			continue
		}
		if ct, ok := stmt.(*CreateTableStmt); !ok || ct.AsSelect == nil {
			t.Errorf("%s: parsed as %T without a query", sql, stmt)
		}
	}
}
