package engine

import "testing"

// CREATE TABLE ... AS SELECT sizes string functions by MySQL 8.4's
// length rules (they were TEXT): QUOTE 2n+2, REPEAT n*k, SPACE k, INSERT
// n+m, MAKE_SET's members and commas, EXPORT_SET 64 on/off and 63
// separators, HEX two digits per byte (16 of a number), TO_BASE64 of 4n
// bytes, MD5 32, SHA2 by its length, CONV 65, FORMAT with 30 decimals,
// and lengths known only per row (SPACE(n), REPEAT(a, n), LPAD(a, n,
// ...), REGEXP_REPLACE) LONGTEXT.
func TestStringFunctionCTASLengths(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE sl (a VARCHAR(5) NOT NULL, b CHAR(3), n INT NOT NULL, d DATE, v VARBINARY(7))",
		"CREATE TABLE slc AS SELECT QUOTE(a) c1, REPEAT(a, 3) c2, SPACE(3) c3, INSERT(a, 1, 1, 'xyz') c4, MAKE_SET(n, a, b) c5, "+
			"EXPORT_SET(n, 'y', 'n') c6, HEX(a) c7, HEX(n) c8, TO_BASE64(a) c9, MD5(a) c10, SHA2(a, 512) c11, CONV(a, 10, 2) c12, "+
			"FORMAT(n, 2) c13, DAYNAME(d) c14, SOUNDEX(a) c15, ELT(n, a, b) c16, SPACE(n) c17, REPEAT(a, n) c18, LPAD(a, n, 'x') c19, "+
			"REGEXP_REPLACE(a, 'x', 'y') c20, HEX(v) c21, REPEAT(v, 2) c22 FROM sl",
	)
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'slc' ORDER BY ORDINAL_POSITION")
	want := "varchar(12) varchar(15) varchar(3) varchar(8) varchar(9) varchar(127) varchar(40) varchar(16) varchar(28) varchar(32) " +
		"varchar(128) varchar(65) varchar(46) varchar(9) varchar(5) varchar(5) longtext longtext longtext longtext varchar(14) varbinary(14)"
	if got != want {
		t.Errorf("column types\n got  %s\n want %s", got, want)
	}
	execAll(t, db, ctx, "CREATE TABLE sld AS SELECT DATE_FORMAT(d, '%Y-%m-%d') c1, DATE_FORMAT(d, '%W %H:%i') c2, "+
		"TIME_FORMAT(d, '%k %p') c3, DATE_FORMAT(d, b) c4, DATE_FORMAT(d, 'é%Y') c5 FROM sl")
	got = queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'sld' ORDER BY ORDINAL_POSITION")
	if want := "varchar(10) varchar(75) varchar(10) varchar(30) varchar(6)"; got != want {
		t.Errorf("date formats\n got  %s\n want %s", got, want)
	}
}
