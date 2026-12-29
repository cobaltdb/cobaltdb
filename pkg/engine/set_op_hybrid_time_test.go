package engine

import (
	"strings"
	"testing"
)

// A hybrid item's TIME value (MAX, IFNULL, a scalar subquery, ...) in a
// set operation column typed DATETIME reaches the column through its
// text, which names no date-time: MySQL 8.4 gives the zero date-time
// with warning 1292, and a strict CREATE TABLE ... SELECT fails, while a
// plain TIME column's value is put on the statement's day.
func TestSetOpHybridTimeBesideDate(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE s2 (id INT PRIMARY KEY, ts DATE, tm TIME(2))",
		"INSERT INTO s2 VALUES (1, '2024-01-02', '10:00:00.50')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]string{
		"SELECT MAX(tm) AS c1 FROM s2 UNION SELECT ts FROM s2":                          "0000-00-00 00:00:00.00 2024-01-02 00:00:00.00",
		"SELECT IFNULL(tm, tm) FROM s2 UNION ALL SELECT ts FROM s2":                     "0000-00-00 00:00:00.00 2024-01-02 00:00:00.00",
		"SELECT ts FROM s2 UNION ALL SELECT (SELECT MAX(tm) FROM s2)":                   "2024-01-02 00:00:00.00 0000-00-00 00:00:00.00",
		"SELECT * FROM (SELECT MAX(tm) AS c1 FROM s2 UNION SELECT ts FROM s2) x":        "0000-00-00 00:00:00.00 2024-01-02 00:00:00.00",
		"SELECT LEFT(tm, 2) FROM (SELECT tm FROM s2 UNION SELECT ts FROM s2) x LIMIT 1": "20",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	queryRowsText(t, db, ctx, "SELECT MAX(tm) AS c1 FROM s2 UNION SELECT ts FROM s2")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "Incorrect datetime value: '10:00:00.50' for column 'c1' at row 1") {
		t.Errorf("warnings %q", got)
	}
	_, err := db.Exec(ctx, "CREATE TABLE sy AS SELECT MAX(tm) AS c1 FROM s2 UNION SELECT ts FROM s2")
	if err == nil || !strings.Contains(err.Error(), "Incorrect datetime value: '10:00:00.50' for column 'c1' at row 1") {
		t.Fatalf("strict CTAS: %v", err)
	}
}
