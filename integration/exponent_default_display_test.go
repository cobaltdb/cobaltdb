package integration

import "testing"

// An exponent literal default of a TIME column is shown as the value the
// column stores, as MySQL 8.4 shows it: TIME DEFAULT 1.5e3 is 00:15:00
// (the text was read as a TIME string, 00:00:00).
func TestExponentDefaultDisplay(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE tdf (id INT, a TIME DEFAULT 1.5e3, d TIME(1) DEFAULT 1.25e2, f DATETIME DEFAULT 2.024010112e13)")
	got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tdf' AND COLUMN_DEFAULT IS NOT NULL ORDER BY ORDINAL_POSITION")
	if want := "a|00:15:00;d|00:01:25.0;f|2024-01-01 12:00:00"; got != want {
		t.Errorf("COLUMN_DEFAULT = %q, want %q", got, want)
	}
}
