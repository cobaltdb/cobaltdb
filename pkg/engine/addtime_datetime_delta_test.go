package engine

import (
	"context"
	"testing"
)

// ADDTIME/SUBTIME refuse a date-time interval with NULL, read a
// 'T'-separated one by its leading number, and ROUND of a hex literal
// with negative digits rounds a DOUBLE half to even, as MySQL 8.4 does;
// AVG of integers is MySQL's nine-digit truncated DECIMAL quotient.
func TestAddTimeDatetimeDeltaAndHexRound(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE av (id INT PRIMARY KEY, i INT)",
		"INSERT INTO av VALUES (1, -7), (2, 0), (3, 2147483647), (4, 0), (5, -7), (6, 0), (7, NULL), (8, 100)",
		"CREATE TABLE avt (c TEXT)",
		"INSERT INTO avt SELECT AVG(i) FROM av")
	for q, want := range map[string]string{
		"SELECT c FROM avt": "306783390.428571428",
		"SELECT ADDTIME('10:00:00', '2024-02-29 13:45:10'), SUBTIME('10:00:00', '20240229010000'), ADDTIME('10:00:00', 20240229010000)": "<nil>,<nil>,<nil>",
		"SELECT ADDTIME('10:00:00', '2024-02-29T01:00:00'), ADDTIME('10:00:00', '2024-02-29'), ADDTIME('10:00:00', '1 01:00:00')":       "10:20:24,10:20:24,35:00:00",
		"SELECT ROUND(0x41, -1), ROUND(0x41), ROUND(x'05', -1)":                                                                         "60,65,0",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
