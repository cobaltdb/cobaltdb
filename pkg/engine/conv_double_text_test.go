package engine

import "testing"

// CONV/BIN/OCT read their number as text (a DOUBLE's MySQL text, a
// DECIMAL's digits), and integers next to a DECIMAL keep their digits and
// take its scale, as in MySQL 8.4.
func TestConvDoubleTextAndIntegerDecimals(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE ti (i INT, d DECIMAL(6,2))",
		"INSERT INTO ti VALUES (5, 1.5)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	q := "SELECT BIN(1e19), OCT(2.5e20), CONV(1.5e17, 10, 2), BIN(12345678901234567.5), BIN(1e15), " +
		"CONCAT(IFNULL(123456789012345678, 2.5)), CONCAT(IFNULL(i, 2.5)), CONCAT(IFNULL(CAST(5 AS UNSIGNED), 2.5)), " +
		"CONCAT(CAST(7 AS SIGNED) / 2) FROM ti"
	want := "1,2,1,101011110111000101010001011101011010110100101110000111,1," +
		"123456789012345678.0,5.0,5.0,3.5000"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}
