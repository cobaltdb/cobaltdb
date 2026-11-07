package integration

import "testing"

// MySQL functions that failed with "unknown function"; the expected values
// were produced by MySQL 8.4. JSON_KEYS printed a Go slice ([a b]).
func TestMySQLMoreFunctions(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, tc := range []struct{ expr, want string }{
		{"DAYNAME('2024-03-10')", "Sunday"},
		{"MONTHNAME('2024-03-10')", "March"},
		{"QUARTER('2024-05-01')", "2"},
		{"TO_DAYS('2024-01-01')", "739251"},
		{"TO_DAYS('1960-05-05')", "716000"},
		{"FROM_DAYS(739251)", "2024-01-01"},
		{"MAKEDATE(2024,60)", "2024-02-29"},
		{"MAKETIME(10,20,30)", "10:20:30"},
		{"SEC_TO_TIME(3661)", "01:01:01"},
		{"SEC_TO_TIME(-90000)", "-25:00:00"},
		// TIME(x) keeps x's fractional digits (TIME of a DATETIME(3)
		// value) and reads TIME values past 23 hours or negative (the
		// fraction was dropped and '25:00:00' was NULL).
		{"TIME('2024-01-02 03:04:05.123')", "03:04:05.123"},
		{"TIME('2024-01-02 03:04:05.120000')", "03:04:05.120000"},
		{"TIME('03:04:05.5')", "03:04:05.5"},
		{"TIME('25:00:00')", "25:00:00"},
		{"TIME('-01:02:03.5')", "-01:02:03.5"},
		{"TIME(123456)", "12:34:56"},
		{"TIME('12:30')", "12:30:00"},
		{"TIME('2024-01-02 03:04:05')", "03:04:05"},
		{"TIME('abc')", "NULL"},
		{"TIME_TO_SEC('01:01:01')", "3661"},
		{"TIME_TO_SEC('-25:00:00')", "-90000"},
		// HOUR/MINUTE/SECOND of TIME values: negative and past 24 hours
		// (they returned NULL).
		{"HOUR('-01:00:00')", "1"},
		{"HOUR('100:20:30')", "100"},
		{"MINUTE('100:20:30')", "20"},
		{"SECOND('-00:00:07')", "7"},
		{"HOUR('2024-01-02 13:14:15')", "13"},
		{"MINUTE('2024-01-02 13:14:15.5')", "14"},
		{"HOUR(123456)", "12"},
		{"TIMEDIFF('10:00:00','08:30:00')", "01:30:00"},
		{"TIMEDIFF('2024-01-02 00:00:00','2024-01-01 22:00:00')", "02:00:00"},
		{"ADDTIME('10:00:00','01:30:00')", "11:30:00"},
		{"SUBTIME('2024-01-01 00:00:00','00:00:01')", "2023-12-31 23:59:59"},
		{"TIME_FORMAT('10:05:03','%H:%i %p')", "10:05 AM"},
		{"PERIOD_ADD(202401,13)", "202502"},
		{"PERIOD_DIFF(202403,202401)", "2"},
		{"CONVERT_TZ('2024-01-01 00:00:00','+00:00','+03:00')", "2024-01-01 03:00:00"},
		{"FORMAT(1234567.891,2)", "1,234,567.89"},
		{"FORMAT(-1234.5,0)", "-1,235"},
		{"FORMAT(2.5,0)", "3"},
		{"FORMAT('12345.678',1)", "12,345.7"},
		{"BIT_COUNT(7)", "3"},
		{"CONV('ff',16,10)", "255"},
		{"CONV(255,10,2)", "11111111"},
		{"CONV('-1',10,16)", "FFFFFFFFFFFFFFFF"},
		{"INET_ATON('10.0.0.1')", "167772161"},
		{"INET_NTOA(167772161)", "10.0.0.1"},
		{"BIN_TO_UUID(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db', 1), 1)", "6ccd780c-baba-1026-9564-5b8c656024db"},
		{"HEX(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db', 1))", "1026BABA6CCD780C95645B8C656024DB"},
		{"STRCMP('a','b')", "-1"},
		{"FIND_IN_SET('b','a,b,c')", "2"},
		{"MAKE_SET(5,'a','b','c')", "a,c"},
		{"EXPORT_SET(5,'Y','N',',',4)", "Y,N,Y,N"},
		{"SOUNDEX('Robert')", "R163"},
		{"SOUNDEX('Tymczak')", "T520"},
		{"ANY_VALUE(3)", "3"},
		{"JSON_KEYS('{\"bb\":1,\"a\":2,\"c\":3}')", "[\"a\", \"c\", \"bb\"]"},
	} {
		if got := rowsToStr(t, db, ctx, "SELECT "+tc.expr); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.expr, got, tc.want)
		}
	}
	// Without a session value yet: LAST_INSERT_ID() is 0, ROW_COUNT() -1.
	if got := rowsToStr(t, db, ctx, "SELECT LAST_INSERT_ID(), ROW_COUNT(), LAST_INSERT_ID(5)"); got != "0|-1|5" {
		t.Errorf("session function fallbacks: %s", got)
	}
}
