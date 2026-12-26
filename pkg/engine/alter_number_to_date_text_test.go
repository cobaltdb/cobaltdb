package engine

import (
	"strings"
	"testing"
)

// MODIFY from a number column to DATE/DATETIME converts each value
// through its text, as MySQL 8.4's copy does: INT 121 is '121' (no date)
// where an INSERT of 121 is 2000-01-21, a DECIMAL keeps its scale and a
// FLOAT has six digits.
func TestAlterNumberToDateReadsText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE dm2 (i INT, a DOUBLE, b FLOAT, c DOUBLE(12,3), d DECIMAL(10,2))",
		"INSERT INTO dm2 VALUES (12, 12, 12, 12, 12), (121, 121, 121, 121, 121), (20240101, 20240101.5, 20240101.5, 20240101.5, 20240101.5)," +
			" (240101, 240101, 240101, 240101, 240101), (1, 1.5, 1.5, 1.5, 1.5)",
		"SET sql_mode = ''",
		"ALTER TABLE dm2 MODIFY i DATE, MODIFY a DATE, MODIFY b DATE, MODIFY c DATE, MODIFY d DATE",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	want := "0000-00-00,0000-00-00,0000-00-00,2012-00-00,0000-00-00 0000-00-00,0000-00-00,0000-00-00,2012-01-00,2012-01-00" +
		" 2024-01-01,2024-01-01,2024-01-00,0000-00-00,0000-00-00 2024-01-01,2024-01-01,2024-01-01,2024-01-01,2024-01-01" +
		" 0000-00-00,0000-00-00,0000-00-00,0000-00-00,0000-00-00"
	if got := queryRowsText(t, db, ctx, "SELECT * FROM dm2"); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
	db2, ctx2 := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE dm1 (c0 DECIMAL(10,2), c1 DOUBLE(12,3))",
		"INSERT INTO dm1 VALUES (13, 12), (20240101, 20240102)",
	} {
		if _, err := db2.Exec(ctx2, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	_, err := db2.Exec(ctx2, "ALTER TABLE dm1 MODIFY c1 DATE")
	if err == nil || !strings.Contains(err.Error(), "'12.000'") {
		t.Errorf("strict MODIFY: got %v", err)
	}
}
