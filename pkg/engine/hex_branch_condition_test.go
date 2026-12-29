package engine

import "testing"

// A hex literal an IF or CASE chooses is its number wherever a condition
// reads it: the right operand of AND/OR, IS TRUE/FALSE, XOR and WHERE,
// as MySQL 8.4 reads it ('A' as text is false, 0x41 as a number true).
func TestHexBranchInConditions(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE hb (id INT PRIMARY KEY, n INT)",
		"INSERT INTO hb VALUES (1, 1), (2, 2), (3, 3)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT NULL OR CASE WHEN NULL THEN 'abc' ELSE 0x41 END":          "true",
		"SELECT 1 AND IF(0, 'x', 0x41)":                                   "true",
		"SELECT 0 OR IF(1, 'abc', 0x41)":                                  "false",
		"SELECT IF(0, 'x', 0x41) IS TRUE":                                 "true",
		"SELECT CASE WHEN 1 THEN 0x41 END IS NOT FALSE":                   "true",
		"SELECT IF(0, 'x', 0x41) XOR 0":                                   "true",
		"SELECT id FROM hb WHERE IF(n > 1, 0x41, 0x00) ORDER BY id":       "2 3",
		"SELECT id FROM hb WHERE NULL OR IF(n = 1, 0x41, '') ORDER BY id": "1",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	if _, err := db.Exec(ctx, "DELETE FROM hb WHERE IF(n > 2, 0x41, 0x00)"); err != nil {
		t.Fatal(err)
	}
	if got := queryRowsText(t, db, ctx, "SELECT id FROM hb ORDER BY id"); got != "1 2" {
		t.Errorf("after DELETE: %q, want \"1 2\"", got)
	}
}
