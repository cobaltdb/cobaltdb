package integration

import (
	"strings"
	"testing"
)

// A temporal column of precision 0 and a CURRENT_TIMESTAMP(0) default are
// shown as MySQL 8.4 shows them, `timestamp ... DEFAULT CURRENT_TIMESTAMP`,
// in SHOW CREATE TABLE and information_schema.COLUMNS. Prisma's
// migrations declare TIMESTAMP(0) and CURRENT_TIMESTAMP(0); the (0) was
// kept, so schema diffs against MySQL reported every such column.
func TestZeroPrecisionTemporalDisplay(t *testing.T) {
	db, ctx := p2db(t)
	if _, err := db.Exec(ctx, "CREATE TABLE tz0 (a TIMESTAMP(0) NULL DEFAULT CURRENT_TIMESTAMP(0) ON UPDATE CURRENT_TIMESTAMP(0), "+
		"b DATETIME(0) DEFAULT NOW(0), c TIME(0), d DATETIME(3) DEFAULT CURRENT_TIMESTAMP(3))"); err != nil {
		t.Fatal(err)
	}
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE tz0")
	for _, want := range []string{
		"`a` timestamp NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,",
		"`b` datetime DEFAULT CURRENT_TIMESTAMP,", "`c` time DEFAULT NULL,",
		"`d` datetime(3) DEFAULT CURRENT_TIMESTAMP(3)",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q: %s", want, got)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT COLUMN_TYPE, COLUMN_DEFAULT, EXTRA FROM information_schema.COLUMNS "+
		"WHERE TABLE_NAME = 'tz0' ORDER BY ORDINAL_POSITION"),
		"timestamp|CURRENT_TIMESTAMP|DEFAULT_GENERATED on update CURRENT_TIMESTAMP;datetime|CURRENT_TIMESTAMP|DEFAULT_GENERATED;"+
			"time|NULL|;datetime(3)|CURRENT_TIMESTAMP(3)|DEFAULT_GENERATED"; got != want {
		t.Errorf("COLUMNS = %q, want %q", got, want)
	}
}
