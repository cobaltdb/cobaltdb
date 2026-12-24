package engine

import "testing"

// CHAR() reads DATE/DATETIME/TIME arguments as their numbers (YYYYMMDD,
// YYYYMMDDhhmmss, hhmmss), as MySQL 8.4's val_int does.
func TestCharReadsTemporalNumbers(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE ch (d DATE, t TIME, dt DATETIME(2), s VARCHAR(20))",
		"INSERT INTO ch VALUES ('2024-01-01', '00:01:05', '2024-01-01 10:00:00.5', '2024-01-01')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	q := "SELECT HEX(CHAR(SEC_TO_TIME(5))), HEX(CHAR(DATE('2024-01-01'))), HEX(CHAR(TIME('00:01:05'))), " +
		"HEX(CHAR(d)), HEX(CHAR(t)), HEX(CHAR(dt)), HEX(CHAR(s)) FROM ch"
	if got, want := queryRowsText(t, db, ctx, q), "05,0134D6E5,69,0134D6E5,69,840949E1,07E8"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
