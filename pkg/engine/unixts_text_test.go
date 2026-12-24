package engine

import (
	"strings"
	"testing"
)

// UNIX_TIMESTAMP of a number keeps its decimals in string contexts (six
// for a DOUBLE), as MySQL 8.4 prints them.
func TestUnixTimestampNumberScaleInText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	if _, err := db.Exec(ctx, "SET time_zone = '+00:00'"); err != nil {
		t.Fatal(err)
	}
	q := "SELECT QUOTE(UNIX_TIMESTAMP(3.14159)), CONCAT(UNIX_TIMESTAMP(20240101.5)), CONCAT(UNIX_TIMESTAMP(1e3)), CONCAT(UNIX_TIMESTAMP(20240101))"
	if got, want := queryRowsText(t, db, ctx, q), "'0.00000',1704067200.0,0.000000,1704067200"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A DECIMAL or TRUE/FALSE written to a date column is named in its 1292
// as MySQL 8.4 words it.
func TestTemporalWriteErrorNamesValueAsWritten(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE zd (id INT, c DATE, d DATETIME(2))",
		"INSERT INTO zd VALUES (1, NULL, NULL)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"UPDATE zd SET c = FALSE":   "incorrect date value: '0'",
		"UPDATE zd SET c = 0.0":     "incorrect date value: '0.0'",
		"UPDATE zd SET d = 1.5 * 2": "incorrect datetime value: '3.0'",
	} {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", q, err, want)
		}
	}
}
