package integration

import "testing"

// An unqualified column of a table inside a parenthesized join group was
// "Unknown column" (only alias.column reached the group): (t1, t2) JOIN
// (t3, t4) ON a < z. A name only one grouped table has, and no other
// table, now reads that column (mysql-test/t/join). And CREATE TABLE
// refuses the types MySQL refuses (1074, 1425, 1426, 1427). Expected
// values are MySQL 8.4's.
func TestJoinGroupUnqualifiedColumnsAndTypeLimits(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t1 (a INT, b INT)")
	mustExec(t, db, ctx, "CREATE TABLE t2 (a2 INT, c INT)")
	mustExec(t, db, ctx, "CREATE TABLE t3 (b3 INT, c3 INT, y INT)")
	mustExec(t, db, ctx, "CREATE TABLE t4 (z INT, c4 INT)")
	mustExec(t, db, ctx, "INSERT INTO t1 VALUES (1,1),(2,2)")
	mustExec(t, db, ctx, "INSERT INTO t2 VALUES (1,10),(2,20)")
	mustExec(t, db, ctx, "INSERT INTO t3 VALUES (1,10,5),(2,20,1)")
	mustExec(t, db, ctx, "INSERT INTO t4 VALUES (5,10),(1,20)")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"comma groups", "SELECT a, z FROM (t1, t2) JOIN (t3, t4) ON (a < z AND c < c3) ORDER BY 1, 2", "1|5;2|5"},
		{"left join group", "SELECT COUNT(*) FROM t1 LEFT JOIN (t3 JOIN t4 ON y = z) ON b = b3 WHERE z IS NOT NULL", "2"},
		{"expression", "SELECT a, z, c4 + 1 AS k FROM t1 JOIN (t3 JOIN t4 ON y = z) ON b = b3 ORDER BY z", "2|1|21;1|5|11"},
		{"subquery keeps its own", "SELECT a FROM t1 JOIN (t3 JOIN t4 ON y = z) ON b = b3 WHERE z IN (SELECT z FROM t4 WHERE c4 > 15)", "2"},
	})
	for _, sql := range []string{
		"CREATE TABLE bad1 (a CHAR(256))",
		"CREATE TABLE bad2 (d DECIMAL(66,0))",
		"CREATE TABLE bad3 (f FLOAT(200,100))",
		"CREATE TABLE bad4 (d DECIMAL(0,11))",
	} {
		if _, err := db.Exec(ctx, sql); err == nil {
			t.Errorf("%s was accepted", sql)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE ok1 (a CHAR(255), b DECIMAL(65,30), c FLOAT(10,2))")
}
