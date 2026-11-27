package integration

import (
	"context"
	"strings"
	"testing"
)

// TestViewTemporalExpressionTypes pins MySQL 8.4's types for temporal
// expressions where no values say them: a view's columns (and an empty
// CREATE TABLE ... AS SELECT). Date arithmetic keeps a DATE for day units
// and makes a DATETIME for time units, DATETIME keeps its precision, and
// DATE()/TIME()/TIMESTAMP()/LAST_DAY()/SEC_TO_TIME()/TIMEDIFF() ... have
// their types. Every one of them was a text column.
func TestViewTemporalExpressionTypes(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tt (id INT PRIMARY KEY, d DATE, dt DATETIME, dt3 DATETIME(3), ts TIMESTAMP NULL, t TIME, t2 TIME(2), s VARCHAR(20))")
	const sel = "SELECT d + INTERVAL 1 DAY a1, d + INTERVAL 1 HOUR a2, dt + INTERVAL 1 DAY a3, dt3 - INTERVAL 2 MINUTE a4, ts + INTERVAL 1 DAY a5, " +
		"DATE_ADD(d, INTERVAL 1 MONTH) a6, DATE_SUB(dt, INTERVAL 1 SECOND) a7, ADDDATE(d, 3) a8, SUBDATE(dt3, 1) a9, DATE(dt) b1, DATE(s) b2, " +
		"TIME(dt) b3, TIMESTAMP(d) b4, LAST_DAY(d) b5, MAKEDATE(2024, 10) b6, FROM_DAYS(700000) b7, SUBTIME(dt3, t) c1, TIMEDIFF(dt, dt) c2, " +
		"SEC_TO_TIME(100) c3, MAKETIME(1,2,3) c4, FROM_UNIXTIME(0) c5, CONVERT_TZ(dt, '+00:00', '+01:00') c6, TIMESTAMPADD(DAY, 1, d) d1, " +
		"TIMESTAMPADD(HOUR, 1, d) d2, DATE(NOW()) d3, d + INTERVAL 1 DAY + INTERVAL 1 HOUR d4 FROM tt"
	want := "a1|date;a2|datetime;a3|datetime;a4|datetime(3);a5|datetime;a6|date;a7|datetime;a8|date;a9|datetime(3);" +
		"b1|date;b2|date;b3|time;b4|datetime;b5|date;b6|date;b7|date;c1|datetime(3);c2|time;c3|time;c4|time;c5|datetime;" +
		"c6|datetime;d1|date;d2|datetime;d3|date;d4|datetime"
	mustExec(t, db, ctx, "CREATE VIEW vt1 AS "+sel)
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'vt1' ORDER BY ORDINAL_POSITION"); got != want {
		t.Errorf("view column types = %s, want %s", got, want)
	}
	mustExec(t, db, ctx, "CREATE TABLE ctt AS "+sel)
	if got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ctt' ORDER BY ORDINAL_POSITION"); got != want {
		t.Errorf("empty CTAS column types = %s, want %s", strings.ReplaceAll(got, ";", "\n"), want)
	}
}
