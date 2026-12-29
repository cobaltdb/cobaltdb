package engine

import (
	"strings"
	"testing"
)

// Only a DATE/DATETIME/TIMESTAMP column's zero-date DEFAULT is refused
// under NO_ZERO_DATE: text and TIME columns keep defaults that read as
// zero dates ('0000-00-00', '10:00:00' as 2010-00-00), as MySQL 8.4.
func TestZeroDateDefaultOnlyForDateColumns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE zd (v VARCHAR(20) DEFAULT '0000-00-00', c CHAR(10) DEFAULT '2020-00-01', t TIME DEFAULT '00:00:00', t2 TIME(2) DEFAULT '10:00:00', y YEAR DEFAULT '2020')")
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_NAME = 'zd' ORDER BY ORDINAL_POSITION"), "0000-00-00 2020-00-01 00:00:00 10:00:00.00 2020"; got != want {
		t.Fatalf("defaults: got %s, want %s", got, want)
	}
	for _, q := range []string{
		"CREATE TABLE zd2 (d DATE DEFAULT '0000-00-00')",
		"CREATE TABLE zd3 (d DATETIME DEFAULT '2020-00-01 10:00:00')",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "Invalid default value for 'd'") {
			t.Errorf("%s: got %v, want 1067", q, err)
		}
	}
}
