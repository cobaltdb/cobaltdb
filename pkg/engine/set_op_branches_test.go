package engine

import (
	"context"
	"strings"
	"testing"
)

// ONLY_FULL_GROUP_BY checks every branch of a set operation, also in a
// derived table, a CTE body, INSERT ... SELECT and CREATE TABLE ...
// SELECT, without the CTE's name in the message, and leaves a branch
// width mismatch to its 1222 error, as MySQL resolves them.
func TestSetOpBranchesOnlyFullGroupBy(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	sess := NewSession()
	sess.SetOnlyFullGroupByChecks(true)
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx, "CREATE TABLE gb (id INT PRIMARY KEY, a INT, b INT)")
	const msg = "In aggregated query without GROUP BY, expression #1 of SELECT list contains nonaggregated column"
	for _, q := range []string{
		"SELECT * FROM (SELECT id, b FROM gb UNION SELECT a, MAX(b) FROM gb) x",
		"WITH w AS (SELECT id, b FROM gb UNION SELECT a, MAX(b) FROM gb) SELECT * FROM w",
		"WITH w AS (SELECT a, MAX(b) FROM gb) SELECT * FROM w",
		"INSERT INTO gb SELECT 5, 5, 5 UNION SELECT a, MAX(b), 1 FROM gb",
		"CREATE TABLE gb2 AS SELECT 5, 5 UNION SELECT a, MAX(b) FROM gb",
		"WITH w AS ((SELECT id, b FROM gb ORDER BY 1 LIMIT 2) UNION SELECT a, MAX(b) FROM gb) SELECT * FROM w",
		"CREATE TABLE gb3 AS (SELECT id, b FROM gb LIMIT 2) UNION ALL SELECT a, MAX(b) FROM gb",
	} {
		var err error
		if strings.HasPrefix(q, "INSERT") || strings.HasPrefix(q, "CREATE") {
			_, err = db.Exec(ctx, q)
		} else {
			_, err = db.Query(ctx, q)
		}
		if err == nil || !strings.Contains(err.Error(), msg) || strings.Contains(err.Error(), "CTE w") {
			t.Errorf("%s: %v, want 1140", q, err)
		}
	}
	if _, err := db.Query(ctx, "SELECT * FROM (SELECT id FROM gb UNION SELECT a, MAX(b) FROM gb) x"); err == nil || !strings.Contains(err.Error(), "different number of columns") {
		t.Errorf("width mismatch: %v, want 1222", err)
	}
}

// A CTE body may start with a parenthesized query.
func TestCTEParenthesizedBody(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"WITH w AS ((SELECT 1 AS a LIMIT 1) UNION SELECT 2) SELECT * FROM w ORDER BY 1":                   "1 2",
		"WITH w AS ((SELECT 1 AS a)) SELECT * FROM w":                                                     "1",
		"WITH RECURSIVE r AS ((SELECT 1 AS n) UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r": "1 2 3",
		"WITH w AS ((SELECT 3 AS a UNION SELECT 1) ORDER BY 1 LIMIT 1) SELECT * FROM w":                   "1",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}

// Set operation columns fold by a case-insensitive column collation of a
// later branch when the first gives none (a literal or a number), and a
// derived set operation's ORDER BY n folds like ORDER BY its name.
func TestSetOpColumnCollationFromLaterBranch(t *testing.T) {
	opts := DefaultOptions()
	opts.DefaultCollation = "utf8mb4_0900_ai_ci"
	db, err := Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	sess := NewSession()
	sess.SetSequentialUpdateSet(true)
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE sc (id INT PRIMARY KEY, c CHAR(2), e ENUM('b','z','x'), n INT)",
		"INSERT INTO sc VALUES (1, 'B', 'b', 1), (2, 'ab', 'x', 2), (3, 'b', 'z', 3)")
	for q, want := range map[string]string{
		"WITH w AS (SELECT 'B' AS c0, n FROM sc UNION ALL SELECT e, n FROM sc) SELECT * FROM w ORDER BY 1, 2 DESC": "B,3 B,2 B,1 b,1 x,2 z,3",
		"SELECT * FROM (SELECT c FROM sc UNION SELECT c FROM sc) x ORDER BY 1":                                     "ab B",
		"SELECT * FROM (SELECT n FROM sc UNION SELECT c FROM sc) x ORDER BY 1":                                     "1 2 3 ab B",
		"WITH w AS (SELECT n FROM sc UNION SELECT c FROM sc) SELECT * FROM w ORDER BY 1":                           "1 2 3 ab B",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}

// Integer types of different signedness merge into the smallest signed
// type holding both (BIGINT UNSIGNED with BIGINT is DECIMAL(20,0)), an
// UNSIGNED type beside a DOUBLE is DOUBLE, and INTERSECT columns are NOT
// NULL where either side is, EXCEPT columns where the left side is.
func TestSetOpUnsignedAndNullability(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE un (ti TINYINT, tu TINYINT UNSIGNED, si SMALLINT, su SMALLINT UNSIGNED, i INT, iu INT UNSIGNED, b BIGINT, bu BIGINT UNSIGNED, f DOUBLE, nn INT NOT NULL)",
		"INSERT INTO un VALUES (1, 2, 3, 4, 5, 6, 7, 8, 1.5, 9)",
		"CREATE TABLE ux AS SELECT iu AS a, tu AS c, bu AS f2, tu AS h, su AS m, tu AS d FROM un UNION SELECT i, ti, b, si, ti, f FROM un",
		"CREATE TABLE ui AS SELECT nn AS a, b AS b FROM un INTERSECT SELECT b, nn FROM un",
		"CREATE TABLE ue AS SELECT nn AS a, b AS b FROM un EXCEPT SELECT b, nn FROM un")
	for table, want := range map[string]string{
		"ux": "a,bigint,YES c,smallint,YES f2,decimal(20,0),YES h,smallint,YES m,mediumint,YES d,double,YES",
		"ui": "a,bigint,NO b,bigint,NO",
		"ue": "a,bigint,NO b,bigint,YES",
	} {
		if got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"' ORDER BY ORDINAL_POSITION"); got != want {
			t.Errorf("%s columns %q, want %q", table, got, want)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT bu FROM un UNION SELECT b FROM un"), "8 7"; got != want {
		t.Errorf("BIGINT UNSIGNED UNION BIGINT: %q, want %q", got, want)
	}
}
