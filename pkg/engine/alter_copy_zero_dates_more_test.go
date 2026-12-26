package engine

import (
	"strings"
	"testing"
)

// An enforced ADD CHECK or ALTER CHECK ... ENFORCED copies the table in
// MySQL 8.4, so a strict session refuses the zero dates the rows hold
// (1292), row by row before their checks; NOT ENFORCED copies nothing.
// MODIFY of date columns to TIME keeps each value's time, zero dates
// included, and columns one ALTER converts together are checked by their
// own conversion only.
func TestAlterCopiesCheckZeroDates(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE zd (id INT PRIMARY KEY, c0 DATETIME NOT NULL, CONSTRAINT ck CHECK (id > 0) NOT ENFORCED)",
		"INSERT IGNORE INTO zd (id) VALUES (1)",
		"ALTER TABLE zd ADD CHECK (id < 100) NOT ENFORCED",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, s := range []string{"ALTER TABLE zd ADD CHECK (id > 0)", "ALTER TABLE zd ALTER CHECK ck ENFORCED"} {
		_, err := db.Exec(ctx, s)
		if err == nil || !strings.Contains(err.Error(), "'0000-00-00 00:00:00'") {
			t.Errorf("%s: got %v, want 1292 for the zero date", s, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO zd VALUES (-1, NOW())"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "ALTER TABLE zd ADD CONSTRAINT pos CHECK (id > 0)"); err == nil || !strings.Contains(err.Error(), "pos") {
		t.Errorf("the check of the first row comes first: got %v", err)
	}

	for _, s := range []string{
		"CREATE TABLE zt (id INT PRIMARY KEY, a DATETIME(2), b DATE, c TIMESTAMP NULL)",
		"SET sql_mode = ''",
		"INSERT INTO zt VALUES (1, '0000-00-00 10:20:30.55', '0000-00-00', '0000-00-00 00:00:00'), (2, '2024-01-01 23:59:59.99', '2024-01-01', '2024-01-01 01:02:03'), (3, '2024-00-00 01:00:00', '2024-02-00', NULL)",
		"SET sql_mode = DEFAULT",
		"ALTER TABLE zt MODIFY a TIME, MODIFY b TIME, MODIFY c TIME",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	want := "1,10:20:31,00:00:00,00:00:00 2,24:00:00,00:00:00,01:02:03 3,01:00:00,00:00:00,<nil>"
	if got := queryRowsText(t, db, ctx, "SELECT * FROM zt ORDER BY id"); got != want {
		t.Errorf("got  %q\nwant %q", got, want)
	}
}
