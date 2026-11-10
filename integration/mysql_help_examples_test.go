package integration

import (
	"strings"
	"testing"
)

// Expressions from MySQL 8.4's own help examples (mysql.help_topic) that
// gave other results here; expected values are MySQL 8.4's.
func TestMySQLHelpExampleSemantics(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"temporal arithmetic", "SELECT SEC_TO_TIME(2378) + 0, TIME('10:11:12') + 0, DATE('2024-01-02') + 0, MAKETIME(1,2,3) * 1, STR_TO_DATE('2024-01-02','%Y-%m-%d') + 0, LAST_DAY('2024-02-10') + 0, CURDATE() + 0 > 20000000, NOW() + 1 > 20000000000000", "3938|101112|20240102|10203|20240102|20240229|true|true"},
		{"bang", "SELECT ! (1+1), ! 1+1, !0, - ! 1", "false|1|true|0"},
		{"math strings", "SELECT ATAN(-2,2) = ATAN2(-2,2), ASIN('foo'), ACOS('1'), SQRT('16x'), LOG('100x') > 4.6", "true|0|0|4|true"},
		{"regexp_replace", "SELECT REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 1, 3), REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 5, 0), REGEXP_REPLACE('abc def ghi', '[a-z]+', 'X', 5, 1), REGEXP_REPLACE('aaa', 'a', 'b', 2)", "abc def X|abc X X|abc X ghi|abb"},
		{"char", "SELECT CHAR(77,77.3,'77.3'), CHAR(77.5), CHAR('77.6')", "MMM|N|M"},
		{"time_format", "SELECT TIME_FORMAT('100:00:00', '%H %k %h %I %l'), TIME_FORMAT('09:05:03', '%l %h %I %k %H')", "100 100 04 04 4|9 09 09 9 09"},
		{"unix_timestamp fraction", "SELECT UNIX_TIMESTAMP('2015-11-13 10:20:19.012'), UNIX_TIMESTAMP('2015-11-13 10:20:19.5')", "1.447410019012e+09|1.4474100195e+09"},
	})
	got := rowsToStr(t, db, ctx, "SELECT LENGTH(NOW(3)), LENGTH(CURTIME(6)), LENGTH(UTC_TIMESTAMP(2)), LENGTH(SYSDATE())")
	if got != "23|15|22|19" {
		t.Errorf("fractional seconds: %s", got)
	}
	if _, err := db.Query(ctx, "SELECT NOW(7)"); err == nil || !strings.Contains(err.Error(), "Too-big precision") {
		t.Errorf("NOW(7): %v", err)
	}
}
