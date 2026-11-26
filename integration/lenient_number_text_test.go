package integration

import "testing"

// Outside strict mode a number written to a short text column is its text
// cut to the column's length, as MySQL 8.4 stores it (INSERT IGNORE of
// 123456 into VARCHAR(4) is '1234'; the number was stored whole), and a
// multi-table UPDATE rounds a DOUBLE half written to an integer column to
// even (ROUND(0.5e0, 1) stores 0, it stored 1).
func TestLenientNumbersIntoShortText(t *testing.T) {
	db, ctx := p2db(t)
	for _, s := range []string{
		"CREATE TABLE wv (id INT PRIMARY KEY, c VARCHAR(4), k CHAR(3), n SMALLINT)",
		"INSERT IGNORE INTO wv (id, c, k) VALUES (1, 123456, 98765), (2, 12.5, 1), (3, -98765, 2)",
		"CREATE TABLE ws2 (id INT, f DOUBLE)",
		"INSERT INTO ws2 VALUES (1, 0.5), (2, 2.5)",
		"UPDATE wv JOIN ws2 ON ws2.id = wv.id SET wv.n = ROUND(ws2.f, 1)",
		"UPDATE IGNORE wv SET k = 4567 WHERE id = 3",
	} {
		mustExec(t, db, ctx, s)
	}
	want := "1|1234|987|0;2|12.5|1|2;3|-987|456|NULL"
	if got := rowsToStr(t, db, ctx, "SELECT * FROM wv ORDER BY id"); got != want {
		t.Errorf("rows = %q, want %q", got, want)
	}
}
