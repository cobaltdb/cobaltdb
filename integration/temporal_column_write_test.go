package integration

import (
	"strings"
	"testing"
)

// DATE, DATETIME and TIMESTAMP columns stored any value as given:
// '2024-02-30', '2024-01-01 25:00:00' and the number 20240315 sat in them
// unchanged, and '2024/03/15' was not normalized. Values are now read as
// MySQL 8.4 reads them (expected results are MySQL's) and impossible ones
// are refused.
func TestTemporalColumnWrites(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(ctx, "CREATE TABLE d (k VARCHAR(20) PRIMARY KEY, a DATE, b DATETIME(2), c TIMESTAMP NULL)"); err != nil {
		t.Fatal(err)
	}
	ok := []string{
		"INSERT INTO d VALUES ('slash','2024/03/15','2024/03/15 10:20:30','2024/03/15')",
		"INSERT INTO d VALUES ('short','24-03-15','24-03-15 1:2:3','24-3-5')",
		"INSERT INTO d VALUES ('digits','20240315','20240315102030','240315')",
		"INSERT INTO d VALUES ('dt_into_date','2024-03-15 10:20:30',NULL,NULL)",
		"INSERT INTO d VALUES ('num',20240315,20240315102030.5,20240315)",
		"INSERT INTO d VALUES ('frac9',NULL,'2024-03-15 10:20:30.123456789','1970-01-01 00:00:01')",
		"INSERT INTO d VALUES ('t',' 2024.03.15 ','2024-03-15T10:20:30','2038-01-19 03:14:07')",
	}
	for _, q := range ok {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	bad := []string{
		"INSERT INTO d VALUES ('e1','2024-02-30',NULL,NULL)",
		"INSERT INTO d VALUES ('e2','2024-00-15',NULL,NULL)",
		"INSERT INTO d VALUES ('e3','abc',NULL,NULL)",
		"INSERT INTO d VALUES ('e4','',NULL,NULL)",
		"INSERT INTO d VALUES ('e5','2024-03-15x',NULL,NULL)",
		"INSERT INTO d VALUES ('e6',NULL,'2024-01-01 25:00:00',NULL)",
		"INSERT INTO d VALUES ('e7',NULL,'2024-03-15 10:61:00',NULL)",
		"INSERT INTO d VALUES ('e8',NULL,NULL,'2038-01-19 03:14:08')",
		"INSERT INTO d VALUES ('e9',NULL,NULL,'1969-12-31 23:59:59')",
		"UPDATE d SET a = '2024-13-01' WHERE k = 'slash'",
	}
	for _, q := range bad {
		_, err := db.Exec(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "incorrect date") {
			t.Errorf("%s: err = %v, want an incorrect date/datetime value error", q, err)
		}
	}
	want := "digits|2024-03-15|2024-03-15 10:20:30.00|2024-03-15 00:00:00;" +
		"dt_into_date|2024-03-15|NULL|NULL;" +
		"frac9|NULL|2024-03-15 10:20:30.12|1970-01-01 00:00:01;" +
		"num|2024-03-15|2024-03-15 10:20:30.50|2024-03-15 00:00:00;" +
		"short|2024-03-15|2024-03-15 01:02:03.00|2024-03-05 00:00:00;" +
		"slash|2024-03-15|2024-03-15 10:20:30.00|2024-03-15 00:00:00;" +
		"t|2024-03-15|2024-03-15 10:20:30.00|2038-01-19 03:14:07"
	if got := rowsToStr(t, db, ctx, "SELECT k, a, b, c FROM d ORDER BY k"); got != want {
		t.Errorf("rows:\n got %s\nwant %s", got, want)
	}
	// YEAR maps two-digit years; VARCHAR cuts trailing spaces past its length.
	for _, q := range []string{
		"CREATE TABLE y (id INT PRIMARY KEY, yr YEAR, s VARCHAR(3))",
		"INSERT INTO y VALUES (1, 24, 'ab   '), (2, 99, NULL), (3, 2024, NULL)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO y VALUES (4, 1900, NULL)"); err == nil {
		t.Error("YEAR 1900 was accepted")
	}
	if got := rowsToStr(t, db, ctx, "SELECT id, yr, CONCAT('[', s, ']') FROM y ORDER BY id"); got != "1|2024|[ab ];2|1999|NULL;3|2024|NULL" {
		t.Errorf("YEAR/VARCHAR rows = %s", got)
	}
}
