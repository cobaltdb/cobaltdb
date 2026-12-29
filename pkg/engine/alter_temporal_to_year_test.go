package engine

import (
	"strings"
	"testing"
)

// ALTER TABLE MODIFY of a DATE, DATETIME or TIME column to YEAR reads
// each value as its number, as MySQL's copy does: 20240304 is out of
// range (1264 when strict, 0000 otherwise), and the TIME 00:20:01 is 2001.
// The year was taken instead (2024, with 1265 when strict).
func TestAlterTemporalColumnToYear(t *testing.T) {
	for _, c := range []struct{ typ, val, mode, want string }{
		{"DATETIME", "'2024-03-04 05:06:07'", "STRICT_TRANS_TABLES", "error 1264"},
		{"DATE", "'2024-03-04'", "", "0"},
		{"TIME", "'10:20:30'", "", "0"},
		{"TIME", "'00:20:01'", "STRICT_TRANS_TABLES", "2001"},
		{"DATE", "'0000-00-00'", "", "0"},
	} {
		db, ctx := mysqlWriteSession(t)
		execAll(t, db, ctx,
			"SET sql_mode = '"+c.mode+"'",
			"CREATE TABLE dy (id INT PRIMARY KEY, c0 "+c.typ+")",
			"INSERT INTO dy VALUES (2, "+c.val+")")
		_, err := db.Exec(ctx, "ALTER TABLE dy MODIFY c0 YEAR")
		got := ""
		if err != nil {
			got = "error"
			if strings.Contains(err.Error(), "out of range") || strings.Contains(err.Error(), "Out of range") {
				got = "error 1264"
			}
		} else {
			got = queryRowsText(t, db, ctx, "SELECT c0 + 0 FROM dy")
		}
		if got != c.want {
			t.Errorf("%s %s [%s]: got %s (%v), want %s", c.typ, c.val, c.mode, got, err, c.want)
		}
	}
}
