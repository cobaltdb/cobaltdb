package integration

import "testing"

// Shapes from MySQL's mysql-test/t/func_str; expected values are MySQL
// 8.4's. SUBSTRING_INDEX with a count past int64 panicked ("slice bounds
// out of range") and failed the query.
func TestMySQLTestSuiteStrings(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"substring_index huge", "SELECT SUBSTRING_INDEX('xyz', 'abc', 9223372036854775807), SUBSTRING_INDEX('a,b,c', ',', 18446744073709551615), SUBSTRING_INDEX('a,b,c', ',', -9223372036854775808), SUBSTRING_INDEX('a,b,c', ',', 1.6), SUBSTRING_INDEX('a,b,c', ',', -1.6)", "xyz|a,b,c|a,b,c|a,b|b,c"},
		{"left right", "SELECT LEFT('hello', NULL), RIGHT('hello', NULL), LEFT('hello', 18446744073709551615), RIGHT('hello', 18446744073709551616)", "NULL|NULL|hello|hello"},
		{"pad and repeat limits", "SELECT RPAD('hello', -1, '1'), LPAD('hi', 5, NULL), LENGTH(REPEAT('a', 100000000)), SPACE(100000000)", "NULL|NULL|NULL|NULL"},
		{"unhex odd", "SELECT HEX(UNHEX('1')), HEX(UNHEX('123')), UNHEX('zz')", "01|0123|NULL"},
		{"sounds like", "SELECT 'mood' SOUNDS LIKE 'mud', 'Glazgo' SOUNDS LIKE 'Liverpool', NULL SOUNDS LIKE 'null'", "true|false|NULL"},
		{"row constructor", "SELECT ROW('a','b','c') = ROW('a','b','c'), ROW(1,2) < ROW(1,3), (1,2) IN (ROW(1,2), ROW(3,4))", "true|true|true"},
		{"locate", "SELECT LOCATE('he','hello',-2), LOCATE('lo','hello',-4294967295), LOCATE('lo','hello',0), LOCATE('lo','hello',3)", "0|0|0|4"},
		{"substring", "SELECT SUBSTRING('hello', -4294967295, 1), SUBSTRING('hello', 18446744073709551615, 1), SUBSTRING('hello', 1, 18446744073709551615), SUBSTRING('ab', -3), SUBSTRING('hello', 2.5, 2)", "||hello||ll"},
		{"benchmark", "SELECT BENCHMARK(NULL, NULL), BENCHMARK(-1, 1), BENCHMARK(1, 1)", "NULL|NULL|0"},
	})
}
