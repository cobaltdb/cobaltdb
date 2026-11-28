package integration

import (
	"context"
	"testing"
)

// TestResultTypesOfCastEnumIfnull pins MySQL 8.4's column types, in CREATE
// TABLE ... AS SELECT and a view's columns: CAST(x AS CHAR[(n)]) is a
// VARCHAR of n or of x's display length, string functions of ENUM/SET
// columns count the longest member (all members and commas for a SET),
// and IFNULL of integers aggregates its arguments' types (an integer
// literal is a BIGINT). They were text, and IFNULL an int; view
// expression columns took utf8mb4_bin instead of the database collation.
func TestResultTypesOfCastEnumIfnull(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ty (id INT PRIMARY KEY, pid INT, b TINYINT, e ENUM('ab','c'), st SET('x','yy'), v VARCHAR(5), y YEAR)")
	const sel = "SELECT CAST(id AS CHAR) cc, CAST(v AS CHAR(3)) c3, CONCAT(v, e) ce, LEFT(e, 1) le, CONCAT(st, '!') cs, UPPER(e) uk, " +
		"IFNULL(pid, 0) a, IFNULL(b, b) b2, IFNULL(b, 0) d, IFNULL(id, 5000000000) f, IFNULL(y, 0) h FROM ty"
	mustExec(t, db, ctx, "CREATE TABLE cty AS "+sel)
	mustExec(t, db, ctx, "CREATE VIEW vy AS "+sel)
	const want = "cc|varchar(11);c3|varchar(3);ce|varchar(7);le|varchar(1);cs|varchar(5);uk|varchar(2);" +
		"a|bigint;b2|tinyint;d|bigint;f|bigint;h|bigint"
	for _, table := range []string{"cty", "vy"} {
		got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"' ORDER BY ORDINAL_POSITION")
		if got != want {
			t.Errorf("%s column types = %s, want %s", table, got, want)
		}
	}
	// Two columns: the wider one's type (MySQL's view of these says
	// bigint, as for every integer expression of display length 10+).
	mustExec(t, db, ctx, "CREATE TABLE cty2 AS SELECT IFNULL(pid, pid) c, IFNULL(pid, b) i FROM ty")
	if got, want := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'cty2' ORDER BY ORDINAL_POSITION"), "c|int;i|int"; got != want {
		t.Errorf("cty2 column types = %s, want %s", got, want)
	}
}
