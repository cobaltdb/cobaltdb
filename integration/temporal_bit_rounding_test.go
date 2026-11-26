package integration

import "testing"

// Bit operators read DATE, DATETIME and TIME values as their numbers, and
// a truth value compared with a TIME is the number 1 or 0, as in MySQL
// 8.4 ('00:16:40' >> 7 read the leading 00).
func TestTemporalBitOperatorsAndTruthComparison(t *testing.T) {
	db, ctx := p2db(t)
	got := rowsToStr(t, db, ctx, "SELECT SEC_TO_TIME(1000) >> 7, SEC_TO_TIME(1000) | 0, "+
		"CAST('2024-01-02' AS DATE) | 0, CAST('10:00:00' AS TIME) ^ 1, SEC_TO_TIME(1000) << 1, "+
		"(0 = 1) >= SEC_TO_TIME(1), (1 = 1) >= SEC_TO_TIME(1)")
	if want := "12|1640|20240102|100001|3280|false|true"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got := rowsToStr(t, db, ctx, "SELECT ~CAST('10:00:00' AS TIME)"); got != "18446744073709451615" {
		t.Errorf("~TIME = %q", got)
	}
}

// A zero DECIMAL computed by - * / % MOD or AVG has no fraction digits in
// JSON and in string columns (MySQL's decimal_make_zero), while a sum
// keeps its scale.
func TestZeroDecimalResultsHaveNoScale(t *testing.T) {
	db, ctx := p2db(t)
	got := rowsToStr(t, db, ctx, "SELECT JSON_ARRAY(1.5 - 1.5, 0.10 * 0, 0.000 / -3, 1.5 % 0.5, MOD(1.50, 0.5), 2.5 - 1.5, 0.00 + 0)")
	if want := "[0, 0, 0, 0, 0, 1.0, 0.00]"; got != want {
		t.Errorf("JSON_ARRAY = %q, want %q", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE zt (id INT PRIMARY KEY, a TEXT, b VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO zt VALUES (1, 1.5 - 1.5, 0.10 * 0)")
	mustExec(t, db, ctx, "CREATE TABLE zs (id INT PRIMARY KEY, i INT)")
	mustExec(t, db, ctx, "INSERT INTO zs VALUES (2, 0)")
	mustExec(t, db, ctx, "INSERT INTO zt (id, a) SELECT id, i / 3 FROM zs")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, a, b FROM zt ORDER BY id"), "1|0|0;2|0|NULL"; got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
}

// Writes MySQL rounds or clips: a fractional date-time stored in a DATE
// column or written to an integer column is rounded to the second first
// (carrying into the date), a DOUBLE written to a BIT column is
// truncated, and a lenient out-of-range BIT value (negative numbers too)
// has every bit set.
func TestTemporalAndBitWriteRounding(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE wr (id INT PRIMARY KEY, d DATE, b BIGINT, u INT UNSIGNED, bt BIT(8))",
		"INSERT INTO wr VALUES (1, '1999-12-31 23:59:59.999', CAST('1999-12-31 23:59:59.999' AS DATETIME(3)), " +
			"CAST('23:59:59.999' AS TIME(3)), 2.7e0)",
		"INSERT INTO wr VALUES (2, 19991231235959.999, 0, 0, 1.5e0)",
		"INSERT IGNORE INTO wr VALUES (3, NULL, NULL, NULL, -100), (4, NULL, NULL, NULL, -1), (5, NULL, NULL, NULL, 300)",
		"CREATE TABLE ws (id INT PRIMARY KEY, t DATETIME(3), f DOUBLE)",
		"INSERT INTO ws VALUES (6, '1999-12-31 23:59:59.999', 2.25)",
		"INSERT INTO wr (id, d, b, bt) SELECT id, t, t, f FROM ws",
	} {
		mustExec(t, db, ctx, s)
	}
	want := "1|2000-01-01|20000101000000|240000|2;2|2000-01-01|0|0|1;3|NULL|NULL|NULL|255;" +
		"4|NULL|NULL|NULL|255;5|NULL|NULL|NULL|255;6|2000-01-01|20000101000000|NULL|2"
	if got := rowsToStr(t, db, ctx, "SELECT id, d, b, u, bt + 0 FROM wr ORDER BY id"); got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
}

// ADDTIME/SUBTIME of a string or number first argument return MySQL's
// string result: six fractional digits with microseconds, none without
// (they kept the arguments' digits), and text with junk after a time is
// read up to it ('12x' is 00:00:12; it was NULL). A TIME/DATETIME first
// argument keeps the wider argument's digits.
func TestAddTimeUntypedResultDigits(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE att (t3 TIME(3), s VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO att VALUES ('00:00:01.500', '00:00:01.5')")
	got := rowsToStr(t, db, ctx, "SELECT ADDTIME('00:00:01.000', '1'), ADDTIME(1.0000, 0.1), ADDTIME(s, 1), "+
		"SUBTIME('00:00:01.000', '00:00:00.5'), ADDTIME('2024-01-01 00:00:00.5', '1'), ADDTIME(t3, '1'), "+
		"ADDTIME(0, '12x'), SUBTIME(5, '1x'), ADDTIME('1x', '0.5x') FROM att")
	want := "00:00:02|00:00:01.100000|00:00:02.500000|00:00:00.500000|2024-01-01 00:00:01.500000|00:00:02.500|" +
		"00:00:12|00:00:04|00:00:01.500000"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
