package engine

import (
	"context"
	"testing"
)

// An ENUM or SET column as a condition is its number (position, bit
// mask), DAYNAME() in a number context is WEEKDAY()'s number, and a hex
// literal in arithmetic is an integer, so a division of it is a DECIMAL
// (do_div_mod digits here; the protocol shows 0.0154).
func TestEnumConditionsDaynameNumberHexDivision(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE en (id INT PRIMARY KEY, e ENUM('0','b'), s SET('0','y'))",
		"INSERT INTO en VALUES (1, '0', '0'), (2, 'b', 'y')")
	for q, want := range map[string]string{
		"SELECT id, IF(e, 'T', 'F'), IF(s, 'T', 'F'), NOT e FROM en ORDER BY id":                       "1,T,T,false 2,T,T,false",
		"SELECT id FROM en WHERE e ORDER BY id":                                                        "1 2",
		"SELECT DAYNAME('2024-02-29') + 0, DAYNAME('2024-02-29') = 3, IF(DAYNAME('2024-02-26'), 1, 2)": "3,true,2",
		"SELECT 1 / 0x41, 0x41 BETWEEN 'A' AND 'B'":                                                    "0.015384615,true",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
