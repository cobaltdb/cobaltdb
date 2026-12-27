package engine

import (
	"strings"
	"testing"
)

// INTO assigns from a parenthesized query, a WITH query and a set
// operation's result, and is 3954 anywhere else, as in MySQL 8.4; these
// forms were ignored (no assignment) or ran as plain queries.
func TestSelectIntoPlacement(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t1 (a INT, b INT)",
		"INSERT INTO t1 VALUES (1, 1), (2, 2)")
	for stmt, want := range map[string]string{
		"(SELECT a INTO @x FROM t1 ORDER BY a DESC LIMIT 1)":                                                        "2",
		"(SELECT a FROM t1 LIMIT 1) INTO @x":                                                                        "1",
		"WITH c AS (SELECT a FROM t1) SELECT a FROM c WHERE a = 2 INTO @x":                                          "2",
		"WITH RECURSIVE c (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM c WHERE n < 3) SELECT MAX(n) INTO @x FROM c": "3",
		"SELECT a FROM t1 UNION SELECT b FROM t1 ORDER BY 1 DESC LIMIT 1 INTO @x":                                   "2",
		"SELECT 7 INTERSECT SELECT 7 INTO @x":                                                                       "7",
		"SELECT a FROM t1 WHERE a = 2 INTO @x FOR UPDATE":                                                           "2",
	} {
		execAll(t, db, ctx, "SET @x = NULL", stmt)
		if got := queryRowsText(t, db, ctx, "SELECT @x"); got != want {
			t.Errorf("%s: @x = %q, want %q", stmt, got, want)
		}
	}
	for stmt, want := range map[string]string{
		"SELECT a FROM t1 UNION SELECT b FROM t1 INTO @x":        "Result consisted of more than one row",
		"SELECT 1 UNION SELECT 2 LIMIT 1 INTO @x, @y":            "different number of columns",
		"SELECT 1 INTO @x UNION SELECT 2":                        "Misplaced INTO clause",
		"SELECT (SELECT a INTO @x FROM t1 LIMIT 1)":              "Misplaced INTO clause",
		"SELECT * FROM (SELECT a INTO @x FROM t1) d":             "Misplaced INTO clause",
		"SELECT a FROM t1 WHERE a IN (SELECT a INTO @x FROM t1)": "Misplaced INTO clause",
		"WITH c AS (SELECT a INTO @x FROM t1) SELECT * FROM c":   "Misplaced INTO clause",
	} {
		if _, err := db.Exec(ctx, stmt); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", stmt, err, want)
		}
	}
}
