package integration

import "testing"

// In BETWEEN over a DATE/DATETIME column, an integer bound that names no
// date is the zero date, as in MySQL 8.4: t BETWEEN 4294967295 AND
// '2024-12-31' holds and t BETWEEN '2023-01-01' AND 99999999999999 does
// not, while fractional bounds compare the column's number. The first was
// false (the column's text was compared with the number).
func TestBetweenTemporalNumberBounds(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE dn (t DATETIME, d DATE)")
	mustExec(t, db, ctx, "INSERT INTO dn VALUES ('2023-12-31 23:59:59', '2023-12-31')")
	want := "true|false|true|false|false|true|true"
	got := rowsToStr(t, db, ctx, `SELECT t BETWEEN 4294967295 AND '2024-12-31', t NOT BETWEEN 4294967295 AND '2024-12-31',
		t BETWEEN 20231231 AND 20240101, d BETWEEN 4294967295 AND 99999999999, t BETWEEN '2023-01-01' AND 99999999999999,
		d BETWEEN 0 AND 20240101, t BETWEEN 1.5 AND 99999999999999.5 FROM dn`)
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}
