package engine

import (
	"context"
	"strings"
	"testing"
)

// queryFails checks that each query fails with an error containing its
// text.
func queryFails(t *testing.T, db *DB, ctx context.Context, cases map[string]string) {
	t.Helper()
	for q, want := range cases {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
}

// Over the MySQL protocol a DATE or DATETIME expression (CAST AS DATE,
// CURDATE(), NOW(), DATE(), FROM_DAYS(), a column plus an INTERVAL)
// compared with a string constant that is no date, or with the zero
// date, fails with 1525, as MySQL 8.4 does, also without FROM and inside
// IF/COALESCE; a one-value IN list counts as =. DATE_ADD of a string,
// TIME() and DATE_FORMAT results are strings and are not checked. Such
// an expression BETWEEN a text bound that is no date reads the bound as
// the zero date.
func TestTemporalExpressionComparedWithBadString(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t (id INT PRIMARY KEY, d DATE, s VARCHAR(20))",
		"INSERT INTO t VALUES (1, '2024-01-01', 'x')")
	queryFails(t, db, ctx, map[string]string{
		"SELECT '' >= FROM_DAYS(10)":                       "Incorrect DATE value: ''",
		"SELECT 'abc' = CURDATE()":                         "Incorrect DATE value: 'abc'",
		"SELECT NOW() > 'zz'":                              "Incorrect DATETIME value: 'zz'",
		"SELECT CAST('2024-01-01' AS DATE) = 'zz'":         "Incorrect DATE value: 'zz'",
		"SELECT IF(CURDATE() = 'x', 1, 0)":                 "Incorrect DATE value: 'x'",
		"SELECT COALESCE(NOW() = 'x', 2)":                  "Incorrect DATETIME value: 'x'",
		"SELECT CURDATE() IN ('x')":                        "Incorrect DATE value: 'x'",
		"SELECT CURDATE() = '0000-00-00'":                  "Incorrect DATE value: '0000-00-00'",
		"SELECT id FROM t WHERE DATE(d) = 'abc'":           "Incorrect DATE value: 'abc'",
		"SELECT id FROM t WHERE d + INTERVAL 1 DAY = 'ab'": "Incorrect DATE value: 'ab'",
		// Constant string functions are folded first (OCT('12x') is '14').
		"SELECT CURDATE() >= QUOTE(DAYOFWEEK(-1))": "Incorrect DATE value: 'NULL'",
		"SELECT STRCMP(CURDATE(), 'abc')":          "Incorrect DATE value: 'abc'",
		"SELECT 0x41 REGEXP ADDTIME(FALSE, 0)":     "Character set 'binary' cannot be used in conjunction with",
		"SELECT LAST_DAY(1) <> OCT('12x')":         "Incorrect DATE value: '14'",
		"SELECT CURDATE() = MD5('a')":              "Incorrect DATE value: '0cc175b9c0f1b6a831c399e269772661'",
		"SELECT CURDATE() = DAYNAME('2024-01-01')": "Incorrect DATE value: 'Monday'",
	})
	for q, want := range map[string]string{
		"SELECT DATE_ADD('2024-01-01', INTERVAL 1 DAY) = 'zz'":              "false",
		"SELECT DATE_FORMAT(NOW(), '%Y') = 'x'":                             "false",
		"SELECT COLLATION(ADDTIME(1, 0)), COLLATION(ADDTIME(CURTIME(), 1))": "utf8mb4_0900_ai_ci,binary",
		"SELECT TIME('10:00:00') = 'zz'":                                    "false",
		"SELECT CURDATE() IN ('zz', '2024-01-01')":                          "false",
		"SELECT CAST('2024-01-01' AS DATE) BETWEEN 'zz' AND '2025-01-01'":   "true",
		"SELECT NOW() BETWEEN 'zz' AND '2999-01-01'":                        "true",
		"SELECT CAST('2024-01-01' AS DATE) BETWEEN '2023-01-01' AND 'zz'":   "false",
		"SELECT CAST('10:00' AS TIME) BETWEEN 'zz' AND '11:00'":             "false",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}

// A regular expression function given a binary string and a character
// string (0x41 REGEXP 'a', a VARBINARY column against a VARCHAR one)
// fails with MySQL's 3995; two binary strings, two character strings
// and BLOB/TEXT columns against text match as before. UNHEX reads a
// DECIMAL argument as its text with the scale, as MySQL does.
func TestRegexpCharsetMismatchAndUnhexDecimal(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE r (id INT PRIMARY KEY, s VARCHAR(10), b VARBINARY(10), t TEXT, bl BLOB)",
		"INSERT INTO r VALUES (1, 'a', 'a', 'a', 'a')")
	queryFails(t, db, ctx, map[string]string{
		"SELECT 'a' REGEXP 0x41":                               "cannot be used in conjunction with 'binary' in call to regexp_like.",
		"SELECT 0x41 REGEXP 'a'":                               "Character set 'binary' cannot be used in conjunction with",
		"SELECT id FROM r WHERE b REGEXP 'a'":                  "Character set 'binary' cannot be used in conjunction with",
		"SELECT id FROM r WHERE s REGEXP b":                    "cannot be used in conjunction with 'binary'",
		"SELECT REGEXP_INSTR(UNHEX('41'), 'A')":                "in call to regexp_instr.",
		"SELECT REGEXP_REPLACE('a', CAST('a' AS BINARY), 'b')": "in call to regexp_replace.",
		"SELECT COALESCE(NULL, 0x41) REGEXP 'A'":               "in call to regexp_like.",
		"SELECT UPPER(0x41) REGEXP 'a'":                        "in call to regexp_like.",
	})
	for q, want := range map[string]string{
		"SELECT 0x41 REGEXP 0x41, 0x41 LIKE 'A', 5 REGEXP 0x35":                   "true,true,true",
		"SELECT id FROM r WHERE b REGEXP 0x61 AND t REGEXP 'a' AND bl REGEXP 'a'": "1",
		"SELECT HEX(UNHEX(1.0000)), HEX(UNHEX(12)), HEX(UNHEX(41.0))":             "<nil>,12,<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}

// String functions read an IF or CASE argument as the text of the branch
// that produced it, with that branch's DECIMAL scale (also next to a
// DOUBLE branch), and DATE_FORMAT of a date with a month and day 0 counts
// the day as the one before the month's first, as MySQL 8.4 does.
func TestBranchTextAndDayZeroDateFormat(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT CONCAT(IF(1, 1.50, 2)), CONCAT(IF(0, 1.50, 2)), LENGTH(IF(1, 1.50, 2))":              "1.50,2,4",
		"SELECT CONCAT(CASE WHEN 1 THEN 1.50 ELSE 2 END), CONCAT(IF(1, 1.50, 2.5e0))":                "1.50,1.50",
		"SELECT LPAD(IF(0, 1, 2.50), 6, '*'), CONCAT(IF(1, 1.50, 2.125))":                            "**2.50,1.50",
		"SELECT DATE_FORMAT('2000-10-00', '%a|%b|%D|%j|%M|%U|%u|%V|%v|%W|%w|%X|%x')":                 "Sat|Oct|0th|274|October|39|39|39|39|Saturday|6|2000|2000",
		"SELECT DATE_FORMAT('2024-03-00 10:11:12', '%a %j %W %H'), DATE_FORMAT(1000, '%W %M %e %Y')": "Thu 060 Thursday 10,Saturday October 0 2000",
		"SELECT DATE_FORMAT('2024-01-00', '%a|%j|%M'), DATE_FORMAT('0000-00-00', '%W')":              "Sun|000|January,<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
