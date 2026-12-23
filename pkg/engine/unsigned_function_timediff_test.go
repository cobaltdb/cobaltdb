package engine

import (
	"context"
	"strings"
	"testing"
)

// Bit operators and CRC32/UUID_SHORT/INET_ATON are BIGINT UNSIGNED in
// MySQL, so + - * going negative with one is 1690; TIMEDIFF types DATE
// arguments as MySQL does.
func TestUnsignedFunctionsAndTimediffDates(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	for _, q := range []string{
		"SELECT 0 - CRC32('a')",
		"SELECT (1 & 1) - 2",
		"SELECT (1 << 2) - 5",
		"SELECT INET_ATON('1.2.3.4') - 16909061",
		"SELECT CRC32('a') * -1",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "BIGINT UNSIGNED value is out of range") {
			t.Errorf("%s: got %v, want BIGINT UNSIGNED out of range", q, err)
		}
	}
	execAll(t, db, ctx,
		"CREATE TABLE td (d DATE, t TIME, dt DATETIME)",
		"INSERT INTO td VALUES ('2024-02-29', '10:00:00', '2024-02-28 12:00:00')")
	for q, want := range map[string]string{
		"SELECT ~0 - 1, CRC32('a') + -1, BIT_COUNT(1) - 2":                                                           "18446744073709551614,3904355906,-1",
		"SELECT TIMEDIFF('2024-02-29', '00:00:00'), TIMEDIFF('2024-02-29', 0), TIMEDIFF('2024-02-29', '2024-02-28')": "00:20:24,00:20:24,00:00:00",
		"SELECT TIMEDIFF(d, t), TIMEDIFF(d, dt), TIMEDIFF(d, '2024-02-28'), TIMEDIFF(t, '2024-02-28') FROM td":       "<nil>,<nil>,24:00:00,09:39:36",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
