package engine

import "testing"

// TestCTASHybridTextType: CREATE TABLE ... AS SELECT gives ANY_VALUE of a
// TEXT column, and a scalar subquery of one, four times its length, and
// GROUP_CONCAT in a scalar subquery its direct type, as MySQL 8.4 does;
// MIN of the column keeps its type.
func TestCTASHybridTextType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"SET SESSION sql_mode = ''",
		"CREATE TABLE ht (id INT, tt TINYTEXT, t TEXT, mt MEDIUMTEXT, b BLOB, s VARCHAR(5))",
		"INSERT INTO ht VALUES (1, 'a', 'b', 'c', 0x41, 'd')",
		"CREATE TABLE htc AS SELECT (SELECT tt FROM ht) a, (SELECT MAX(t) FROM ht) b, (SELECT mt FROM ht) c, "+
			"(SELECT b FROM ht) d, (SELECT GROUP_CONCAT(s) FROM ht) e, MIN(tt) f, ANY_VALUE(mt) g FROM ht")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'htc' ORDER BY ORDINAL_POSITION")
	if want := "varchar(255) mediumtext longtext blob text tinytext longtext"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
}
