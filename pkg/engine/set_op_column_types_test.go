package engine

import "testing"

// Set operation columns take MySQL 8.4's types: character types the
// longer length (CHAR only beside CHAR), an integer literal beside a
// DECIMAL its own digits and beside a character type its text length,
// at the top level, in a derived table and in a CTE's body (typed from
// its values before).
func TestSetOpColumnTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sct (c4 CHAR(4), c2 CHAR(2), v2 VARCHAR(2), v9 VARCHAR(9), d DECIMAL(5,2), e DATE, a INT NOT NULL)",
		"INSERT INTO sct VALUES ('abcd', 'xy', 'pq', 'hello', 1.5, '2024-01-01', 1)",
		"CREATE TABLE sct1 AS SELECT c4, c4 AS a, c4 AS b, v2, v2 AS d, v9 FROM sct UNION SELECT c2, 'zz', v2, 'abcdef', c4, 5 FROM sct",
		"CREATE TABLE sct2 AS SELECT d, d AS d2, d AS d3 FROM sct UNION SELECT 7, 123456, -12",
		"CREATE TABLE sct3 AS SELECT * FROM (SELECT d, c4 FROM sct UNION ALL SELECT 123456, 'abcdef') x",
		"CREATE TABLE sct4 AS WITH w AS (SELECT a, d, e FROM sct UNION SELECT NULL, 7, NULL) SELECT * FROM w")
	for table, want := range map[string]string{
		"sct1": "c4,char(4) a,varchar(4) b,varchar(4) v2,varchar(6) d,varchar(4) v9,varchar(9)",
		"sct2": "d,decimal(5,2) d2,decimal(8,2) d3,decimal(5,2)",
		"sct3": "d,decimal(8,2) c4,varchar(6)",
		"sct4": "a,int d,decimal(5,2) e,date",
	} {
		got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"' ORDER BY ORDINAL_POSITION")
		if got != want {
			t.Errorf("%s columns %q, want %q", table, got, want)
		}
	}
}

// ENUM and SET columns of a set operation are VARCHARs of their display
// length (CHAR beside a CHAR), even beside the same type, as MySQL types
// them; beside a NULL branch an ENUM stays one and sorts by position.
func TestSetOpEnumColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sce (id INT PRIMARY KEY, en ENUM('zz','b','a'), st SET('x','yy'), c2 CHAR(2))",
		"INSERT INTO sce VALUES (1, 'zz', 'x', 'q'), (2, 'b', 'x,yy', 'r'), (3, 'a', '', 's')",
		"CREATE TABLE sce1 AS SELECT en, st, en AS e2, st AS s2 FROM sce UNION SELECT en, st, st, c2 FROM sce")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'sce1' ORDER BY ORDINAL_POSITION"),
		"en,varchar(2) st,varchar(4) e2,varchar(4) s2,char(4)"; got != want {
		t.Errorf("sce1 columns %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT en FROM sce UNION SELECT NULL ORDER BY 1"), "<nil> zz b a"; got != want {
		t.Errorf("ENUM beside NULL ordered %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT en FROM sce UNION SELECT en FROM sce ORDER BY 1"), "a b zz"; got != want {
		t.Errorf("ENUM beside ENUM ordered %q, want %q", got, want)
	}
}

// MySQL's FLOAT merges (FLOAT beside small integers, BIGINT and integer
// literals; DOUBLE beside INT, DECIMAL and DOUBLE), and a TIME beside a
// date makes a DATETIME whose TIME values read on the statement's day.
func TestSetOpFloatAndTimeColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE scf (ti TINYINT, i INT, b BIGINT, u INT UNSIGNED, f FLOAT, g DOUBLE, d DECIMAL(6,2), dt DATE, ts DATETIME(3), tm TIME(2))",
		"INSERT INTO scf VALUES (1, 4, 5, 6, 0.5, 2.5, 1.25, '2024-01-02', '2024-01-02 10:00:00.123', '-01:30:00.5')",
		"CREATE TABLE scf1 AS SELECT f AS a, f AS b, f AS c, f AS d, f AS e, f AS f2, g AS g2, i AS h, tm AS q, tm AS r FROM scf UNION SELECT ti, b, 2, i, u, d, ti, g, dt, ts FROM scf")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'scf1' ORDER BY ORDINAL_POSITION"),
		"a,float b,float c,float d,double e,double f2,double g2,double h,double q,datetime(2) r,datetime(3)"; got != want {
		t.Errorf("scf1 columns %q, want %q", got, want)
	}
	execAll(t, db, ctx, "SET timestamp = 1772625600") // 2026-03-04 12:00:00 UTC
	for q, want := range map[string]string{
		"SELECT tm FROM scf UNION SELECT ts FROM scf ORDER BY 1":                   "2024-01-02 10:00:00.123 2026-03-03 22:29:59.500",
		"SELECT * FROM (SELECT tm FROM scf UNION SELECT dt FROM scf) x ORDER BY 1": "2024-01-02 00:00:00.00 2026-03-03 22:29:59.50",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
}
