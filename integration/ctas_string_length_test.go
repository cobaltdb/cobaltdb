package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCTASStringFunctionLengths pins the VARCHAR(n) MySQL gives string
// function results from their arguments' lengths (INT 11, BIGINT 20,
// DATETIME(3) 23, DECIMAL(6,2) 8, ...), which CREATE TABLE ... AS SELECT
// uses for its columns; they were text. Lengths from MySQL 8.4 (which
// also makes number-only results latin1, not emulated).
func TestCTASStringFunctionLengths(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE s1 (i INT, ui INT UNSIGNED, bi BIGINT, ti TINYINT, si SMALLINT, v VARCHAR(10), c CHAR(3), t TEXT, d DATE, dt DATETIME, dt3 DATETIME(3), dc DECIMAL(6,2), f DOUBLE)")
	mustExec(t, db, ctx, "INSERT INTO s1 VALUES (1, 2, 3, 4, 5, 'abc', 'xy', 'long', '2024-01-01', '2024-01-01 10:00:00', '2024-01-01 10:00:00.5', 1.25, 0.5)")
	mustExec(t, db, ctx, "CREATE TABLE s2 AS SELECT CONCAT(v, c) a1, CONCAT('ab', i) a2, CONCAT(ui) a3, CONCAT(bi) a4, CONCAT(ti, si) a5, "+
		"CONCAT(d) a6, CONCAT(dt) a7, CONCAT(dt3) a8, CONCAT(dc) a9, CONCAT(f) a10, CONCAT_WS('--', v, c) a12, UPPER(v) a13, "+
		"LEFT(v, 3) a14, LPAD(v, 20, '*') a15, TRIM(c) a16, CONCAT(v, NULL) a17, CONCAT(1.5) a18, CONCAT(-12) a19, "+
		"IFNULL(v, c) b8, REPLACE(v, 'a', 'bb') b10, SUBSTRING(v, 2) b11, CONCAT(v, v, v) b12, CONCAT(t) b13 FROM s1")
	got := rowsToStr(t, db, ctx, "SHOW CREATE TABLE s2")
	for _, w := range []string{
		"`a1` varchar(13)", "`a2` varchar(13)", "`a3` varchar(10)", "`a4` varchar(20)", "`a5` varchar(10)",
		"`a6` varchar(10)", "`a7` varchar(19)", "`a8` varchar(23)", "`a9` varchar(8)", "`a10` varchar(22)",
		"`a12` varchar(15)", "`a13` varchar(10)", "`a14` varchar(3)", "`a15` varchar(20)", "`a16` varchar(3)",
		"`a17` varchar(10)", "`a18` varchar(4)", "`a19` varchar(3)", "`b8` varchar(10)", "`b10` varchar(10)",
		"`b11` varchar(9)", "`b12` varchar(30)", "`b13` longtext",
	} {
		if !strings.Contains(got, w) {
			t.Errorf("SHOW CREATE TABLE s2: missing %q in %s", w, got)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT a1, a2, a8, a15 FROM s2"); got != "abcxy|ab1|2024-01-01 10:00:00.500|*****************abc" {
		t.Errorf("values = %s", got)
	}
}
