package engine

import (
	"strings"
	"testing"
)

// TIME, SEC_TO_TIME, MAKETIME, TIMEDIFF and ADDTIME take their argument's
// fractional digits: a DECIMAL column's scale, also for a whole value
// (SEC_TO_TIME(d) of 1.00 is 00:00:01.00), a DOUBLE's six, both in values
// and in the static types a prepare probe or an empty CTAS sees.
func TestTimeArgumentDigits(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE tad (id INT PRIMARY KEY, f DOUBLE, d DECIMAL(6,2), t TIME(2))",
		"INSERT INTO tad VALUES (1, 2, 1.00, '01:00:00')")
	if got := queryRowsText(t, db, ctx, "SELECT SEC_TO_TIME(d), TIME(d), MAKETIME(1, 2, d), TIMEDIFF(d, 1), SEC_TO_TIME(-d) FROM tad"); got != "00:00:01.00,00:00:01.00,01:02:01.00,00:00:00.00,-00:00:01.00" {
		t.Errorf("values %s", got)
	}
	rows, err := db.Query(ctx, "SELECT TIMEDIFF(NULL + 1e0, 1), TIMEDIFF(IF(0, 1.25, NULL), 1), SEC_TO_TIME(IF(0, 1.5, NULL)), MAKETIME(1, 2, IF(0, 1.5, NULL)), TIMEDIFF(f, 1), TIME(d) FROM tad WHERE id = 0")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
	}
	got := strings.Join(rows.ColumnTypeHints(), ",")
	_ = rows.Close()
	if want := "TIME(6),TIME(2),TIME(1),TIME(1),TIME(6),TIME(2)"; got != want {
		t.Errorf("hints %s, want %s", got, want)
	}
}
