package engine

import "testing"

// TIMESTAMP(d, t) reads t as ADDTIME does (a date-time is NULL, a
// number's decimals count) and is a DATETIME of the wider argument's
// digits in CREATE TABLE ... SELECT, six for an argument that is no
// temporal value or literal, as MySQL 8.4 types it.
func TestTimestampTwoArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if got, want := queryRowsText(t, db, ctx, "SELECT TIMESTAMP('2024-01-02', '2024-01-01 01:00'), TIMESTAMP('2024-01-02', 5.5), TIMESTAMP('2024-01-02', '01:00:00.5')"),
		"<nil>,2024-01-02 00:00:05.5,2024-01-02 01:00:00.5"; got != want {
		t.Errorf("TIMESTAMP(d, t) = %s, want %s", got, want)
	}
	execAll(t, db, ctx,
		"CREATE TABLE tsa (d DATE, tm TIME(2), dt DATETIME(3), s VARCHAR(20))",
		"CREATE TABLE tsc AS SELECT TIMESTAMP(d, tm) a, TIMESTAMP(dt, '01:00') b, TIMESTAMP(s, s) c, TIMESTAMP(d, '01:00:00.1234') e, TIMESTAMP(d, 5) f FROM tsa")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tsc' ORDER BY ORDINAL_POSITION")
	if want := "datetime(2) datetime(3) datetime(6) datetime(4) datetime"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
}
