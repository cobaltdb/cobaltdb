package engine

import (
	"strings"
	"testing"
)

// MySQL 8.4's answers: ABS/CEIL/FLOOR/ROUND/TRUNCATE of a string are
// DOUBLE, IF reads its chosen DATE branch's number whatever the other
// branches are (a DOUBLE next to a string or NULL branch: JSON_ARRAY of it
// is [20240229.0]), TIME functions read a number below 1e10 that is no TIME
// as NULL, and GREATEST/LEAST give SEC_TO_TIME their scale.
func TestTextDoublesAndTimeArguments(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT IF(1, LAST_DAY('2024-02-29'), NULL & 2.5) + 0, IF(1, LAST_DAY('2024-02-29'), 'x') + 0, " +
		"SECOND(323032342), HOUR(20240229123456), SEC_TO_TIME(GREATEST(0.1, 1)), " +
		"TIMEDIFF(-10, CEIL(TRIM(''))), SEC_TO_TIME(CEIL('1')), ROUND(ABS('2.5')), JSON_ARRAY(CEIL('1'), FLOOR('3.5'))"
	want := "2.0240229e+07,2.0240229e+07,<nil>,12,00:00:01.0,-00:00:10.000000,00:00:01.000000,2,[1.0, 3.0]"
	if got := queryRowsText(t, db, ctx, q); got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// GREATEST/LEAST of a DATE and numbers are a DATE, read as its number
// (a DOUBLE, as MySQL types it) in arithmetic; a hex literal (not a bit literal) is BIGINT UNSIGNED.
func TestGreatestDateAndHexUnsigned(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE gd (d DATE, dt DATETIME)",
		"INSERT INTO gd VALUES ('2024-01-01', '2024-01-01 10:00:00')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	q := "SELECT GREATEST(d, 20250101123000), GREATEST(d, 20250101) + 0, GREATEST(dt, 20250101), 0x41 - 1, b'1' - 2 FROM gd"
	if got, want := queryRowsText(t, db, ctx, q), "2025-01-01,2.0250101e+07,2025-01-01 00:00:00,64,-1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if _, err := db.Query(ctx, "SELECT 0x41 - 66"); err == nil || !strings.Contains(err.Error(), "(0x41 - 66)") {
		t.Errorf("0x41 - 66: got %v, want 1690", err)
	}
}
