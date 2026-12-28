package engine

import (
	"fmt"
	"strings"
	"testing"
)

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

// TEXT types beside character types take the text type holding the
// longest length in four bytes a character (TEXT UNION TEXT is
// MEDIUMTEXT, also beside a NULL), and temporal types beside character
// types are strings of their display length, as MySQL makes them.
func TestSetOpTextAndTemporalCharacterColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE stc (t TEXT, v VARCHAR(5), e ENUM('x','b'), c CHAR(20), tt TINYTEXT, mt MEDIUMTEXT, dt DATE, ts DATETIME(2), t3 TIME(3))",
		"CREATE TABLE stc1 AS SELECT t AS a, t AS b, tt AS d, tt AS e2, t AS f, NULL AS g, t AS j, t AS m FROM stc UNION SELECT t, v, v, tt, mt, t, e, 5 FROM stc",
		"CREATE TABLE stc2 AS SELECT dt AS a, ts AS b, t3 AS c, dt AS d, dt AS h, t AS i FROM stc UNION SELECT v, v, 'abc', c, 5, dt FROM stc")
	for table, want := range map[string]string{
		"stc1": "a,mediumtext b,mediumtext d,text e2,text f,longtext g,mediumtext j,mediumtext m,mediumtext",
		"stc2": "a,varchar(10) b,varchar(22) c,varchar(14) d,char(20) h,varchar(10) i,mediumtext",
	} {
		if got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"' ORDER BY ORDINAL_POSITION"); got != want {
			t.Errorf("%s columns %q, want %q", table, got, want)
		}
	}
}

// FLOAT merges depend on the branch order (BIGINT then FLOAT is double,
// FLOAT then BIGINT float), FLOAT(M,D) merges as a FLOAT, and a YEAR
// merges as a four-digit integer taking the other integer's type, as a
// string of four characters beside a character type and with a date.
func TestSetOpFloatOrderAndYearColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sfy (y YEAR, ti TINYINT, si SMALLINT, i INT, b BIGINT, d DECIMAL(5,2), f FLOAT, f52 FLOAT(5,2), v VARCHAR(3), dt DATE)",
		"CREATE TABLE sfy1 AS SELECT b AS a, ti AS b2, i AS e, 5 AS j, f AS k, f AS m, f AS o FROM sfy UNION SELECT f, f, f, f, b, 5, f52 FROM sfy",
		"CREATE TABLE sfy2 AS SELECT y AS b2, y AS c, y AS f2, y AS g, y AS h, y AS j, y AS l FROM sfy UNION SELECT si, i, d, f, v, dt, NULL FROM sfy")
	for table, want := range map[string]string{
		"sfy1": "a,double b2,float e,double j,double k,float m,float o,float",
		"sfy2": "b2,smallint c,int f2,decimal(6,2) g,float h,varchar(4) j,varchar(10) l,year",
	} {
		if got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"' ORDER BY ORDINAL_POSITION"); got != want {
			t.Errorf("%s columns %q, want %q", table, got, want)
		}
	}
}

// A number beside a character or temporal type is a string of its
// display length, CHAR beside a CHAR, as MySQL makes it.
func TestSetOpNumberBesideCharacterColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE snc (ti TINYINT, i INT, u INT UNSIGNED, d DECIMAL(6,2), f FLOAT, g DOUBLE, v VARCHAR(3), c CHAR(2), t TEXT, e ENUM('x','yy'), dt DATE)",
		"INSERT INTO snc VALUES (1, 2, 4, 1.25, 0.5, 2.5, 'ab', 'C', 'tt', 'yy', '2024-01-02')",
		"CREATE TABLE snc1 AS SELECT ti AS a, i AS b, u AS c2, d AS d2, f AS h, g AS j, i AS k, i AS l, 2.5 AS p, i AS q, f AS r FROM snc UNION SELECT v, v, v, v, v, v, c, t, v, e, dt FROM snc")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'snc1' ORDER BY ORDINAL_POSITION"),
		"a,varchar(4) b,varchar(11) c2,varchar(10) d2,varchar(8) h,varchar(12) j,varchar(22) k,char(11) l,mediumtext p,varchar(4) q,varchar(11) r,varchar(12)"; got != want {
		t.Errorf("snc1 columns %q, want %q", got, want)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT i FROM snc UNION SELECT v FROM snc ORDER BY 1"), "2 ab"; got != want {
		t.Errorf("INT UNION VARCHAR: %q, want %q", got, want)
	}
}

// A derived set operation column whose text branch has no rows is still
// a string column: the numbers of the other branch come back as text.
func TestDerivedSetOpNumbersBesideEmptyTextBranch(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sne (id INT PRIMARY KEY, d DECIMAL(6,2), f DOUBLE, c CHAR(3))",
		"INSERT INTO sne VALUES (1, 1.5, 2.5, 'a')")
	for q, want := range map[string]string{
		"WITH w AS (SELECT d AS c1 FROM sne UNION SELECT c FROM sne WHERE id > 100) SELECT * FROM w":             "1.50",
		"SELECT * FROM (SELECT f FROM sne INTERSECT SELECT f FROM sne UNION SELECT c FROM sne WHERE id > 100) w": "2.5",
		"SELECT * FROM (SELECT id FROM sne EXCEPT ALL SELECT 'abc' FROM sne) w":                                  "1",
		"SELECT * FROM (SELECT CONCAT(c, 'x') FROM sne WHERE id > 100 UNION SELECT id FROM sne) w":               "1",
		"WITH w AS ((SELECT c FROM sne WHERE id > 100 LIMIT 1) UNION SELECT d FROM sne) SELECT * FROM w":         "1.50",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		var got []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprintf("%T %v", v, v))
		}
		rows.Close()
		if len(got) != 1 || got[0] != "string "+want {
			t.Errorf("%s: %v, want string %s", q, got, want)
		}
	}
}

// A top-level set operation of a date beside numbers is a string column:
// the numbers come back as text and sort as text, as in MySQL.
func TestSetOpDateBesideNumbersSortsAsText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sdn (id INT PRIMARY KEY, i INT, dt DATE)",
		"INSERT INTO sdn VALUES (1, -1, '2024-01-02'), (2, -3, NULL), (3, 1, NULL)")
	if got, want := queryRowsText(t, db, ctx, "SELECT dt FROM sdn WHERE dt IS NOT NULL UNION SELECT i FROM sdn ORDER BY 1"), "-1 -3 1 2024-01-02"; got != want {
		t.Errorf("DATE UNION INT: %q, want %q", got, want)
	}
}

// A parenthesized branch is typed by its query: (SELECT -5 ... LIMIT 2)
// beside a VARCHAR(9) is varchar(9), and (SELECT NULL ...) takes the
// other branch's type.
func TestSetOpParenthesizedLiteralBranch(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE spl (id INT PRIMARY KEY, v VARCHAR(9), dt DATETIME)",
		"INSERT INTO spl VALUES (1, 'a', '2024-01-02 10:00:00')",
		"CREATE TABLE spl1 AS SELECT v AS a, dt AS b FROM spl UNION (SELECT -5, NULL FROM spl LIMIT 2)")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'spl1' ORDER BY ORDINAL_POSITION"), "a,varchar(9) b,datetime"; got != want {
		t.Errorf("spl1 columns %q, want %q", got, want)
	}
}

// TIME + INTERVAL of days or more is a DATETIME of the TIME's digits,
// smaller units a TIME, as MySQL types it: a set operation of it with a
// DATE column is DATETIME(2).
func TestTimePlusIntervalStaticType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE tpi (id INT PRIMARY KEY, tm TIME(2), ts DATE)",
		"INSERT INTO tpi VALUES (1, '10:00:00.5', '2024-01-02')",
		"CREATE TABLE tpi1 AS SELECT tm + INTERVAL 1 DAY AS a FROM tpi UNION ALL SELECT ts FROM tpi",
		"CREATE TABLE tpi2 AS SELECT tm + INTERVAL '1 1' DAY_HOUR AS a, tm + INTERVAL 1 HOUR AS b, tm + INTERVAL 1 MICROSECOND AS c FROM tpi WHERE 0")
	for table, want := range map[string]string{
		"tpi1": "a,datetime(2)",
		"tpi2": "a,datetime(2) b,time(2) c,time(6)",
	} {
		if got := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"' ORDER BY ORDINAL_POSITION"); got != want {
			t.Errorf("%s columns %q, want %q", table, got, want)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT a FROM tpi1 ORDER BY 1"), "2024-01-02 00:00:00.00 "; !strings.HasPrefix(got, want) {
		t.Errorf("tpi1 rows %q, want prefix %q", got, want)
	}
}

// An integer literal beside a CHAR column is CHAR of its text length.
func TestSetOpIntegerLiteralBesideChar(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE slc (c CHAR(3), d DATE)",
		"CREATE TABLE slc1 AS SELECT 1 AS a, -12345 AS b, 2.5 AS c2, d AS e FROM slc UNION SELECT c, c, c, 7 FROM slc")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'slc1' ORDER BY ORDINAL_POSITION"), "a,char(3) b,char(6) c2,char(4) e,varchar(10)"; got != want {
		t.Errorf("slc1 columns %q, want %q", got, want)
	}
}

// A DECIMAL branch item beside text is stored as MySQL stores the value
// in the string column: with its digits (SUM(d) of a DECIMAL(6,2) is
// '-3.50', d * 2 '-7.00'), an AVG or a quotient with nine-digit words,
// truncated, aliased or not, at the top level and in derived tables.
func TestSetOpDecimalItemsBesideText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sdt (id INT PRIMARY KEY, d DECIMAL(6,2))",
		"INSERT INTO sdt VALUES (1, -3.5), (2, 1.25)")
	for q, want := range map[string]string{
		"SELECT SUM(d) s FROM sdt GROUP BY id UNION SELECT 'B'":                             "-3.50 1.25 B",
		"SELECT * FROM (SELECT SUM(d) c FROM sdt GROUP BY id UNION SELECT 'B') x":           "-3.50 1.25 B",
		"SELECT * FROM (SELECT d * 2 c FROM sdt UNION SELECT 'B') x":                        "-7.00 2.50 B",
		"SELECT AVG(d) FROM sdt GROUP BY id UNION ALL SELECT 'B'":                           "-3.500000000 1.250000000 B",
		"SELECT d / 3 FROM sdt UNION SELECT 'B'":                                            "-1.166666666 0.416666666 B",
		"SELECT AVG(d) FROM sdt UNION SELECT 'B'":                                           "-1.125000000 B",
		"WITH w AS (SELECT AVG(d) a FROM sdt GROUP BY id UNION SELECT 'B') SELECT * FROM w": "-3.500000000 1.250000000 B",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}

// MySQL types a set operation's columns over all branches at once: a
// DATE beside a DATETIME stays its text when a CHAR branch anywhere in
// the operation makes the column a string, so '2023-05-05' and
// '2023-05-05 00:00:00' are two rows (the inner UNION ALL widened the
// DATE first), at the top level, streamed, in derived tables and CTEs.
func TestSetOpDatesBesideTextBranchStayText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE swd (id INT PRIMARY KEY, dt DATE, ts DATETIME, tm TIME, c CHAR(3))",
		"INSERT INTO swd VALUES (1, '2023-05-05', '2023-05-05 00:00:00', '10:00:00', 'ab')",
		"CREATE TABLE swd2 (id INT PRIMARY KEY, dt DATE)")
	for q, want := range map[string]string{
		"SELECT dt FROM swd UNION ALL SELECT ts FROM swd UNION SELECT c FROM swd ORDER BY 1":                             "2023-05-05 2023-05-05 00:00:00 ab",
		"SELECT tm FROM swd UNION ALL SELECT dt FROM swd UNION SELECT c FROM swd ORDER BY 1":                             "10:00:00 2023-05-05 ab",
		"SELECT dt FROM swd UNION SELECT ts FROM swd EXCEPT SELECT c FROM swd ORDER BY 1":                                "2023-05-05 2023-05-05 00:00:00",
		"SELECT dt FROM swd INTERSECT SELECT ts FROM swd UNION SELECT c FROM swd":                                        "ab",
		"SELECT * FROM (SELECT dt FROM swd UNION ALL SELECT ts FROM swd UNION SELECT c FROM swd) x ORDER BY 1":           "2023-05-05 2023-05-05 00:00:00 ab",
		"WITH w AS (SELECT dt FROM swd UNION SELECT ts FROM swd UNION ALL SELECT c FROM swd) SELECT * FROM w ORDER BY 1": "2023-05-05 2023-05-05 00:00:00 ab",
		// A number branch makes the column a string too.
		"SELECT dt FROM swd UNION ALL SELECT ts FROM swd UNION SELECT id + 1 FROM swd ORDER BY 1": "2 2023-05-05 2023-05-05 00:00:00",
		// Without a text branch the DATE still meets the DATETIME.
		"SELECT dt FROM swd UNION SELECT ts FROM swd UNION SELECT NULL FROM swd ORDER BY 1": "<nil> 2023-05-05 00:00:00",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	// Streamed: more rows than the probe reads.
	var vals []string
	for i := 1; i <= 5000; i++ {
		vals = append(vals, fmt.Sprintf("(%d, '2023-05-05')", i))
	}
	execAll(t, db, ctx, "INSERT INTO swd2 VALUES "+strings.Join(vals, ", "))
	if got, want := queryRowsText(t, db, ctx, "SELECT dt FROM swd2 UNION ALL SELECT ts FROM swd UNION SELECT c FROM swd"), "2023-05-05 2023-05-05 00:00:00 ab"; got != want {
		t.Errorf("streamed = %q, want %q", got, want)
	}
}

// A DATE/DATETIME/TIME branch that reads no rows still makes a derived
// set operation's numbers text, as MySQL types TIME UNION DOUBLE as
// VARCHAR (the derived column went out as DOUBLE).
func TestDerivedSetOpNumbersBesideEmptyTemporalBranch(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE stb (id INT PRIMARY KEY, dt DATE, tm TIME, f DOUBLE)",
		"INSERT INTO stb VALUES (1, '2024-01-01', '10:00:00', 2.5)")
	for _, q := range []string{
		"SELECT * FROM (SELECT tm FROM stb WHERE id > 5 UNION SELECT f FROM stb) w",
		"SELECT * FROM (SELECT tm FROM stb INTERSECT SELECT dt FROM stb UNION SELECT f FROM stb) w",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(q, err)
		}
		var got []interface{}
		for _, r := range rows.rows {
			got = append(got, r[0])
		}
		rows.Close()
		if len(got) != 1 || got[0] != "2.5" {
			t.Errorf("%s = %#v, want the text 2.5", q, got)
		}
	}
}

// A column that is a string over the whole set operation (a number
// branch beside a temporal one) stores each number with its own
// branch's digits, as MySQL does: 123456 UNION 2.5 UNION tm keeps
// '123456' and d EXCEPT ALL 0.125 UNION ALL dt keeps '1.5' (the inner
// DECIMAL node's scale gave '123456.0' and '1.500').
func TestSetOpTreeStringColumnKeepsBranchDigits(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sxt (id INT PRIMARY KEY, d DECIMAL(4,1), dt DATE, tm TIME)",
		"INSERT INTO sxt VALUES (1, 1.5, '2024-01-02', '10:00:00')")
	for q, want := range map[string]string{
		"SELECT 123456 FROM sxt UNION SELECT 2.5 UNION SELECT tm FROM sxt ORDER BY 1":                "10:00:00 123456 2.5",
		"SELECT * FROM (SELECT d FROM sxt UNION SELECT 0.125 UNION SELECT dt FROM sxt) x ORDER BY 1": "0.125 1.5 2024-01-02",
		"SELECT d FROM sxt EXCEPT ALL SELECT 0.125 UNION ALL SELECT dt FROM sxt ORDER BY 1":          "1.5 2024-01-02",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}

// A set operation's column is typed once over all its branches, as
// MySQL does: a TEXT branch counts 65,535 characters however many
// operators follow (TEXT UNION CHAR(3) UNION NULL is mediumtext, not the
// longtext of MEDIUMTEXT UNION CHAR), a binary branch makes the column
// binary of the longest side in bytes (four a character), a BLOB beside a
// BLOB or TEXT type, and a CTAS of a set operation makes a VARCHAR or
// VARBINARY over 512 TEXT or BLOB, while a derived table's column reading
// one keeps its type. MySQL 8.4's types.
func TestSetOpTextAndBinaryColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE stb (v VARCHAR(9), v3 VARCHAR(300), w VARCHAR(600), t TEXT, c CHAR(3), tt TINYTEXT, b BLOB, tb TINYBLOB, vb VARBINARY(10), wb VARBINARY(600), bn BINARY(4), i INT, d DATE)")
	for i, c := range []struct{ q, want string }{
		{"SELECT v FROM stb UNION SELECT t FROM stb EXCEPT SELECT c FROM stb", "mediumtext"},
		{"SELECT t FROM stb UNION SELECT c FROM stb UNION SELECT NULL", "mediumtext"},
		{"SELECT t FROM stb UNION SELECT t FROM stb UNION SELECT t FROM stb", "mediumtext"},
		{"SELECT tt FROM stb UNION SELECT v3 FROM stb UNION SELECT c FROM stb", "text"},
		{"SELECT v FROM stb UNION (SELECT t FROM stb UNION SELECT c FROM stb)", "mediumtext"},
		{"SELECT b FROM stb UNION SELECT c FROM stb", "blob"},
		{"SELECT tb FROM stb UNION SELECT v FROM stb", "tinyblob"},
		{"SELECT tb FROM stb UNION SELECT tt FROM stb", "blob"},
		{"SELECT b FROM stb UNION SELECT t FROM stb", "mediumblob"},
		{"SELECT vb FROM stb UNION SELECT v FROM stb", "varbinary(36)"},
		{"SELECT bn FROM stb UNION SELECT c FROM stb", "binary(12)"},
		{"SELECT vb FROM stb UNION SELECT i FROM stb", "varbinary(11)"},
		{"SELECT vb FROM stb UNION SELECT d FROM stb", "varbinary(10)"},
		{"SELECT vb FROM stb UNION SELECT v3 FROM stb", "blob"},
		{"SELECT t FROM stb UNION SELECT v FROM stb UNION SELECT vb FROM stb", "mediumblob"},
		{"SELECT w FROM stb UNION SELECT v FROM stb", "text"},
		{"SELECT wb FROM stb UNION ALL SELECT v FROM stb", "blob"},
		{"SELECT * FROM (SELECT DISTINCT w FROM stb) d", "varchar(600)"},
		{"WITH c AS (SELECT w FROM stb) SELECT * FROM c", "varchar(600)"},
	} {
		table := fmt.Sprintf("stb%d", i)
		execAll(t, db, ctx, "CREATE TABLE "+table+" AS "+c.q)
		if got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = '"+table+"'"); got != c.want {
			t.Errorf("%s: %q, want %q", c.q, got, c.want)
		}
	}
}
