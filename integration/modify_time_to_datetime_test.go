package integration

import "testing"

// ALTER TABLE MODIFY from TIME to DATETIME/TIMESTAMP/DATE puts each time on
// the statement's day (past 24 hours on later days, negative on earlier
// ones), as MySQL 8.4 does; it failed with 1292.
func TestModifyTimeToDatetime(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE tm (a TIME, b TIME, c TIME(2), d TIME)")
	mustExec(t, db, ctx, "INSERT INTO tm VALUES ('10:20:30', '25:00:00', '-01:00:00.5', '30:00:00')")
	mustExec(t, db, ctx, "ALTER TABLE tm MODIFY a DATETIME, MODIFY b TIMESTAMP NULL, MODIFY c DATETIME(2), MODIFY d DATE")
	got := rowsToStr(t, db, ctx, `SELECT a = TIMESTAMP(CURDATE(), '10:20:30'), b = TIMESTAMP(CURDATE() + INTERVAL 1 DAY, '01:00:00'),
		c = TIMESTAMP(CURDATE() - INTERVAL 1 DAY, '22:59:59.50'), d = CURDATE() + INTERVAL 1 DAY FROM tm`)
	if got != "true|true|true|true" {
		t.Fatalf("got %q (%s)", got, rowsToStr(t, db, ctx, "SELECT * FROM tm"))
	}
}
