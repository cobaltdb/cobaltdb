package integration

import (
	"strings"
	"testing"
)

// Literal defaults of integer columns are shown as the column stores them,
// as MySQL 8.4 does: SMALLINT DEFAULT 2.75 is '3', INT DEFAULT '7.5' is
// '8', TINYINT DEFAULT -2.5 is '-3', INT DEFAULT 0x10 is '16'. They were
// shown as written (INT DEFAULT 0x10 as an expression default).
func TestIntegerDefaultDisplay(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, `CREATE TABLE nd (a SMALLINT UNSIGNED DEFAULT 2.75, b INT DEFAULT '7.5', e TINYINT DEFAULT -2.5,
		j INT DEFAULT 0x10, l BIGINT UNSIGNED DEFAULT 18446744073709551615, k DOUBLE DEFAULT '2.50')`)
	show := rowsToStr(t, db, ctx, "SHOW CREATE TABLE nd")
	for _, want := range []string{
		"`a` smallint unsigned DEFAULT '3'", "`b` int DEFAULT '8'", "`e` tinyint DEFAULT '-3'",
		"`j` int DEFAULT '16'", "`l` bigint unsigned DEFAULT '18446744073709551615'", "`k` double DEFAULT '2.5'",
	} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE lacks %q:\n%s", want, show)
		}
	}
	got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(COLUMN_DEFAULT ORDER BY ORDINAL_POSITION SEPARATOR '|') FROM information_schema.COLUMNS WHERE TABLE_NAME = 'nd'")
	if got != "3|8|-3|16|18446744073709551615|2.5" {
		t.Fatalf("COLUMN_DEFAULT = %q", got)
	}
}
