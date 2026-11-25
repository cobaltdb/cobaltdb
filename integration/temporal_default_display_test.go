package integration

import (
	"strings"
	"testing"
)

// Literal defaults of DATE/DATETIME/TIMESTAMP/TIME/YEAR columns are shown
// as the column stores them, as MySQL 8.4 does: DATE '2024-1-2' is
// '2024-01-02', TIME(2) '10:00:00' is '10:00:00.00', YEAR 24 is '2024'.
// They were shown as written.
func TestTemporalDefaultDisplay(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, `CREATE TABLE dfz (a TIME(2) DEFAULT '10:00:00', b DATETIME(3) DEFAULT '2024-01-01',
		c DATE DEFAULT '2024-1-2', d TIME DEFAULT '1:2', f YEAR DEFAULT 24,
		g TIMESTAMP(1) NULL DEFAULT '2024-01-01 10:00:00.25', h DATETIME DEFAULT CURRENT_TIMESTAMP,
		i DATE DEFAULT NULL, j YEAR DEFAULT '1999')`)
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE dfz")
	for _, want := range []string{
		"`a` time(2) DEFAULT '10:00:00.00'",
		"`b` datetime(3) DEFAULT '2024-01-01 00:00:00.000'",
		"`c` date DEFAULT '2024-01-02'",
		"`d` time DEFAULT '01:02:00'",
		"`f` year DEFAULT '2024'",
		"`g` timestamp(1) NULL DEFAULT '2024-01-01 10:00:00.3'",
		"`h` datetime DEFAULT CURRENT_TIMESTAMP",
		"`i` date DEFAULT NULL",
		"`j` year DEFAULT '1999'",
	} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, show)
		}
	}
	want := "10:00:00.00|2024-01-01 00:00:00.000|2024-01-02|01:02:00|2024|2024-01-01 10:00:00.3|CURRENT_TIMESTAMP|NULL|1999"
	got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(COALESCE(COLUMN_DEFAULT, 'NULL') ORDER BY ORDINAL_POSITION SEPARATOR '|') FROM information_schema.COLUMNS WHERE TABLE_NAME = 'dfz'")
	if got != want {
		t.Fatalf("COLUMN_DEFAULT: got %q, want %q", got, want)
	}
	// The table still loads from what SHOW CREATE TABLE prints.
	mustExec(t, db, ctx, "DROP TABLE dfz")
	mustExec(t, db, ctx, strings.SplitN(show, "|", 2)[1])
}
