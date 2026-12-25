package engine

import (
	"strings"
	"testing"
)

// CAST of a text to SIGNED/UNSIGNED gives MySQL 8.4's conditions for its
// leading integer: 1105 for a negative one to UNSIGNED and one past
// BIGINT to SIGNED, 1292 past 64 bits; ADDTIME of a literal is read as
// its text there.
func TestCastIntegerTextConditions(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CAST('-5' AS UNSIGNED), CAST('18446744073709551615' AS SIGNED), CAST('99999999999999999999' AS UNSIGNED), CAST(ADDTIME('10:00:00', 1) AS SIGNED), ADDTIME('10:00:00', 1) + 0"
	if got, want := queryRowsText(t, db, ctx, q), "18446744073709551611,-1,18446744073709551615,10,100001"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	want := "Warning,0,Cast to unsigned converted negative integer to its positive complement" +
		" Warning,0,Cast to signed converted positive out-of-range integer to its negative complement" +
		" Warning,0,Truncated incorrect INTEGER value: '99999999999999999999'" +
		" Warning,0,Truncated incorrect INTEGER value: '10:00:01'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE cu (u BIGINT UNSIGNED)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO cu VALUES (CAST('-5' AS UNSIGNED))"); err != nil {
		t.Errorf("strict INSERT: 1105 is a warning, got %v", err)
	}
}

// A comparison is an integer operand of unsigned arithmetic, and the
// 1690 writes comparisons and ISNULL as MySQL prints them.
func TestUnsignedArithmeticWithComparisons(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT (0 << 0) - (1 >= 0)":             "((0 << 0) - (1 >= 0))",
		"SELECT (0 << ISNULL('x')) - 1":          "((0 << ('x' is null)) - 1)",
		"SELECT (1 <=> 2) - CAST(2 AS UNSIGNED)": "((1 <=> 2) - cast(2 as unsigned))",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "out of range in '"+want+"'") {
			t.Errorf("%s: err = %v, want 1690 naming %s", q, err, want)
		}
	}
}

// MOD of a string or DOUBLE argument, and arithmetic over a string
// function, are DOUBLE as in MySQL: JSON writes 1.0, TIMEDIFF six digits.
func TestModAndStringFunctionArithmeticAreDouble(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT JSON_ARRAY(MOD('7', 2), MOD(7, 2), MOD(LEFT('77', 1), 2), LEFT('77', 1) + 0), TIMEDIFF('12', MOD(LEFT(-9, 2), 30))"
	if got, want := queryRowsText(t, db, ctx, q), "[1.0, 1, 1.0, 7.0],00:00:21.000000"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// ADDTIME/SUBTIME of a DATE or DATETIME zero date are NULL, while a zero
// date given as text is read as a time.
func TestAddTimeOfZeroDateIsNull(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT ADDTIME(FROM_DAYS(0), 1), SUBTIME(FROM_DAYS(0), 1), ADDTIME('0000-00-00', 1), ADDTIME(FROM_DAYS(739000), 1)"
	if got, want := queryRowsText(t, db, ctx, q), "<nil>,<nil>,00:00:01,2023-04-25 00:00:01"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// GREATEST/LEAST of TIME values are a TIME: its number in arithmetic and
// conditions, TIME in result metadata.
func TestGreatestOfTimesIsTime(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE tt (a TIME, b TIME)",
		"INSERT INTO tt VALUES ('00:00:59', '00:01:00')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	q := "SELECT GREATEST(a, b) + 0, IF(LEAST(a, b), 1, 2), GREATEST(TIME('00:00:59'), TIME('00:01:00')) + 0, GREATEST(a, '1:00') FROM tt"
	if got, want := queryRowsText(t, db, ctx, q), "100,1,100,1:00"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT LEAST(TIME('00:00:59'), TIME('00:01:00')), GREATEST(NOW(), CURDATE())")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if hints != "TIME|DATETIME" {
		t.Errorf("hints %s, want TIME|DATETIME", hints)
	}
}

// A DECIMAL pattern of LIKE is its text with its scale: 1 LIKE 1.0000 is 0.
func TestLikeDecimalPattern(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT 1 LIKE 1.0000, '1.5000' LIKE (3/2), 10 LIKE 1e1"
	if got, want := queryRowsText(t, db, ctx, q), "false,true,true"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// TIME() of an IF or CASE choosing a DATE reads it as midnight.
func TestTimeOfChosenDateBranch(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT TIME(CASE WHEN 1 THEN FROM_DAYS(2024) ELSE CONCAT_WS(-0.75, 0) END), TIME(IF(0, FROM_DAYS(2024), '10:30'))"
	if got, want := queryRowsText(t, db, ctx, q), "00:00:00,10:30:00"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// An exact DECIMAL argument of a date function is a date number, not
// date text: YEAR('1.0000') is 2001, YEAR of the DECIMAL 1.0000 NULL.
func TestDateFunctionsReadExactDecimalsAsNumbers(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT YEAR('1.0000'), YEAR(MOD(1.0000, 18446744073709551615)), DAY(MOD(20240100.0000, 18446744073709551615))"
	if got, want := queryRowsText(t, db, ctx, q), "2001,<nil>,0"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A string whose leading digits end at a point is read in MySQL's
// internal format: fixed field widths, the point a delimiter unless it
// follows the seconds.
func TestInternalFormatDateStrings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT DATE('0.112'), TIMESTAMP('20240105.5'), TIMESTAMP('1212121.5'), TIMESTAMP('121212123456.5'), DATE('123.0105'), DAYOFWEEK('0.112x')"
	want := "2000-11-02,2024-01-05 05:00:00,2012-12-12 01:05:00,2012-12-12 12:34:56.5,2012-03-01,5"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// CAST(x AS DATE | DATETIME) warns 1292 for a value that is no date or
// is read up to junk, and a strict data change fails with it.
func TestTemporalCastWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CAST('x' AS DATE), CAST(1.5e0 AS DATE), CAST('2024-01-05 10:30x' AS DATETIME), CAST('10:30x' AS TIME), CAST(9999999 AS TIME)"
	if got, want := queryRowsText(t, db, ctx, q), "<nil>,<nil>,2024-01-05 10:30:00,10:30:00,<nil>"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	want := "Warning,0,Incorrect datetime value: 'x'" +
		" Warning,0,Incorrect datetime value: '1.5'" +
		" Warning,0,Truncated incorrect datetime value: '2024-01-05 10:30x'" +
		" Warning,0,Truncated incorrect time value: '10:30x'" +
		" Warning,0,Truncated incorrect time value: '9999999'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE tc (d DATE)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO tc VALUES (CAST('x' AS DATE))"); err == nil || !strings.Contains(err.Error(), "Incorrect datetime value: 'x'") {
		t.Errorf("strict INSERT: err = %v", err)
	}
}

// INTERVAL arithmetic on a TIME value keeps the larger of its and the
// interval's fractional digits, also when the day units make it a
// DATETIME, while a time-shaped string is read as a date-time (NULL).
func TestTimeIntervalArithmeticDigits(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT CAST('00:01:40' AS TIME(3)) + INTERVAL 1.5 SECOND, CAST('00:01:40' AS TIME(1)) + INTERVAL 1.25 SECOND," +
		" '00:01:40' + INTERVAL 1.5 SECOND, ADDDATE('10:00:00', INTERVAL 1 HOUR), SEC_TO_TIME(100) + INTERVAL 1 SECOND," +
		" RIGHT(SEC_TO_TIME('100') + INTERVAL 1 DAY, 15)"
	want := "00:01:41.500,00:01:41.25,<nil>,<nil>,00:01:41,00:01:40.000000"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// EXTRACT's time units read text as HOUR() does, TIME arguments past
// TIME's range are clipped (with their fraction) and numbers below 1e10
// that are no TIME are NULL, each with MySQL's 1292.
func TestTimeArgumentsPastRange(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT EXTRACT(HOUR FROM '20240105'), EXTRACT(MINUTE FROM '2024-02-29'), EXTRACT(HOUR FROM '1:2:3abc')," +
		" EXTRACT(HOUR FROM '0000-00-00 10:00:00'), TIME('20240105.5'), HOUR('839:00:00'), HOUR(20240105.5)"
	if got, want := queryRowsText(t, db, ctx, q), "838,20,1,10,838:59:59.0,838,<nil>"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	want := "Warning,0,Truncated incorrect time value: '20240105'" +
		" Warning,0,Truncated incorrect time value: '2024-02-29'" +
		" Warning,0,Truncated incorrect time value: '1:2:3abc'" +
		" Warning,0,Truncated incorrect time value: '20240105.5'" +
		" Warning,0,Truncated incorrect time value: '839:00:00'" +
		" Warning,0,Truncated incorrect time value: '20240105.5'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
}

// A TIME result clipped to 838:59:59 warns 1292 with the value computed,
// and two date texts are read as times by their leading numbers.
func TestClippedTimeResultsWarn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT ADDTIME('500:00:00', '500:00:00'), SEC_TO_TIME(3020400), MAKETIME(839, 0, 1.25)," +
		" TIMEDIFF('2024-01-01', '2023-01-01'), TIME_FORMAT('20240105', '%H')"
	if got, want := queryRowsText(t, db, ctx, q), "838:59:59,838:59:59,838:59:59.00,00:00:01,838"; got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	want := "Warning,0,Truncated incorrect time value: '1000:00:00'" +
		" Warning,0,Truncated incorrect time value: '3020400'" +
		" Warning,0,Truncated incorrect time value: '839:00:01.25'" +
		" Warning,0,Truncated incorrect time value: '2024-01-01'" +
		" Warning,0,Truncated incorrect time value: '2023-01-01'" +
		" Warning,0,Truncated incorrect time value: '20240105'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != want {
		t.Errorf("warnings = %q, want %q", got, want)
	}
}

// MAKEDATE, MAKETIME, WEEK and EXPORT_SET read integer parameters as
// MySQL's val_int does (rounded, text by its leading integer, saturated),
// WEEK keeps a mode's three low bits and MAKEDATE ends at 9999.
func TestDateFunctionIntegerParameters(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT MAKEDATE(2024.5, 1.5), MAKEDATE('2024x', 1), MAKEDATE(9999, 366), MAKETIME(1.5, 2.5, 3)," +
		" MAKETIME(1e20, 0, 0), WEEK('2024-01-07', 8), WEEK('2024-01-07', -1), EXPORT_SET(5.5, 'Y', 'N', ',', 4.5)"
	want := "2025-01-02,2024-01-01,<nil>,02:03:03,838:59:59,1,1,N,Y,Y,N,N"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	wantWarnings := "Warning,0,Truncated incorrect INTEGER value: '2024x'" +
		" Warning,0,Truncated incorrect time value: '9223372036854775807:00:00'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != wantWarnings {
		t.Errorf("warnings = %q, want %q", got, wantWarnings)
	}
}

// TIMESTAMPADD reads a text amount as MySQL does (a DECIMAL for SECOND,
// else its leading integer) and FORMAT rounds its decimals parameter.
func TestTimestampAddTextAmountAndFormatDecimals(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT TIMESTAMPADD(MONTH, '2x', '2024-01-31'), TIMESTAMPADD(SECOND, '2x', '2024-01-01')," +
		" TIMESTAMPADD(MINUTE, '1.5', '2024-01-01'), FORMAT(1234.5678, 1.5), FORMAT(1, '2x')"
	want := "2024-03-31,2024-01-01 00:00:02,2024-01-01 00:01:00,1,234.57,1.00"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
	wantWarnings := "Warning,0,Truncated incorrect INTEGER value: '2x'" +
		" Warning,0,Truncated incorrect DECIMAL value: '2x'" +
		" Warning,0,Truncated incorrect INTEGER value: '1.5'" +
		" Warning,0,Truncated incorrect INTEGER value: '2x'"
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); got != wantWarnings {
		t.Errorf("warnings = %q, want %q", got, wantWarnings)
	}
}
