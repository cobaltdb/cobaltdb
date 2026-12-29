package query

import (
	"strings"
	"testing"
)

// TestDeprecationWarnings pins MySQL 8.4's parser warnings for deprecated
// type and character set syntax, in statement order.
func TestDeprecationWarnings(t *testing.T) {
	codes := func(sql string, types bool) string {
		var out []string
		for _, w := range DeprecationWarnings(sql, types) {
			d := w.(*DeprecationWarning)
			out = append(out, strings.SplitN(d.Msg, " ", 2)[0]+"/"+itoa(d.Code))
		}
		return strings.Join(out, " ")
	}
	for _, c := range []struct {
		sql   string
		types bool
		want  string
	}{
		{"CREATE TABLE t (a TINYINT(1), b SMALLINT ZEROFILL, c INT(11) ZEROFILL)", true, "Integer/1681 The/1681 The/1681 Integer/1681"},
		{"CREATE TABLE t (a FLOAT(7,3) UNSIGNED ZEROFILL, b FLOAT(10), c DECIMAL(5,2) UNSIGNED, d BOOL, e SERIAL)", true, "The/1681 Specifying/1681 UNSIGNED/1681 UNSIGNED/1681"},
		{"CREATE TABLE t (y YEAR(4), n NATIONAL CHAR(3), v NVARCHAR(2), d INT DEFAULT (YEAR(4)))", true, "'YEAR(4)'/1287 NATIONAL/NCHAR/NVARCHAR/3720 NATIONAL/NCHAR/NVARCHAR/3720"},
		{"CREATE TABLE t (a CHAR(2) CHARACTER SET utf8 COLLATE utf8_general_ci) DEFAULT CHARSET=utf8mb3", true, "'utf8'/3719 'utf8mb3_general_ci'/3778 'utf8mb3'/1287"},
		{"SET NAMES 'utf8mb3' COLLATE 'utf8mb3_bin'", false, "'utf8mb3'/1287 'utf8mb3_bin'/3778"},
		{"SELECT CONVERT('a' USING utf8), CAST(1 AS NCHAR), YEAR(4), 1 AS nchar", false, "'utf8'/3719 NATIONAL/NCHAR/NVARCHAR/3720"},
		{"SELECT INT(11), 'utf8', _utf8'x' FROM t JOIN u USING (a)", false, ""},
		{"SHOW CHARACTER SET LIKE 'utf8%'", false, ""},
		{"SELECT BINARY('a'), CONVERT('a', BINARY), CAST('a' AS BINARY(2)), x'41' = BINARY x'41'", false, "'BINARY/1287 'BINARY/1287"},
		{"CREATE TABLE t (c CHAR(3) BINARY, d VARCHAR(3) CHARACTER SET binary, e TEXT BINARY, f BINARY(3))", true, "'BINARY/1287 'BINARY/1287"},
	} {
		if got := codes(c.sql, c.types); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	s := ""
	for ; n > 0; n /= 10 {
		s = string(rune('0'+n%10)) + s
	}
	return s
}
