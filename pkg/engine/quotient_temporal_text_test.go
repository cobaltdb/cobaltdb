package engine

import (
	"strings"
	"testing"
)

// A quotient written to a date column is named in its 1292 at its nine
// internal digits, also by INSERT ... SELECT, as MySQL 8.4 words it.
func TestQuotientIntoDateColumnMessage(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{"CREATE TABLE qd (i INT, d DATE)", "CREATE TABLE qs (i INT)", "INSERT INTO qs VALUES (1)", "INSERT INTO qd VALUES (1, NULL)"} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]string{
		"UPDATE qd SET d = i / 3":                 "'0.333333333'",
		"INSERT INTO qd (d) SELECT i / 7 FROM qs": "'0.142857142'",
		"INSERT INTO qd (d) SELECT 2.50 FROM qs":  "'2.50'",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an error naming %s", q, err, want)
		}
	}
}
