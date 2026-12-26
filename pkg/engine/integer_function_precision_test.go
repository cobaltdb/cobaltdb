package engine

import (
	"strings"
	"testing"
)

// DECIMAL results built on integer functions take MySQL 8.4's digits for
// the function (AVG(MONTH(d)) is DECIMAL(6,4), SUM(LENGTH(s))
// DECIMAL(31,0), AVG of a BIGINT function DECIMAL(24,4)), TIME_TO_SEC is
// an int, and MIN/MAX of an integer divide as a DECIMAL (MAX(n) / 2 is
// 1.5000).
func TestIntegerFunctionDecimalPrecision(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ip (n INT, d DATE, s VARCHAR(5), j JSON, tm TIME)",
		"INSERT INTO ip VALUES (3, '2024-01-02', 'abc', '[1]', '10:00:00')",
		"CREATE TABLE ipc AS SELECT AVG(MONTH(d)) a, SUM(LENGTH(s)) b, AVG(JSON_LENGTH(j)) c, AVG(DAYOFYEAR(d)) e, "+
			"AVG(s LIKE 'a%') f, AVG(CRC32(s)) g, TIME_TO_SEC(tm) h, MAX(MONTH(d)) / 2 i, MAX(n) / 2 k FROM ip GROUP BY tm")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ipc' ORDER BY ORDINAL_POSITION")
	if want := "decimal(6,4) decimal(31,0) decimal(24,4) decimal(7,4) decimal(5,4) decimal(14,4) int decimal(6,4) decimal(14,4)"; got != want {
		t.Errorf("CTAS columns\n got  %s\n want %s", got, want)
	}
	rows, err := db.Query(ctx, "SELECT MAX(n) / 2, MAX(MONTH(d)) / 2, MIN(n) * 1.5 FROM ip")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "DECIMAL(14,4)|DECIMAL(6,4)|DECIMAL(12,1)"; hints != want {
		t.Errorf("hints %s, want %s", hints, want)
	}
}
