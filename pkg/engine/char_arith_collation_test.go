package engine

import (
	"context"
	"testing"
)

// Arithmetic with a CHAR, VARCHAR, TEXT, BLOB, ENUM or SET column is a
// DOUBLE in MySQL, so writing its half value to an integer column and
// ROUND of it round half to even.
func TestCharacterColumnArithmeticIsDouble(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE sc (id INT PRIMARY KEY, s VARCHAR(10), b BLOB, y INT, e ENUM('a','b','c'))",
		"INSERT INTO sc VALUES (1, '3.5', '2.5', 0, 'b'), (2, '2.5', '0.5', 0, 'c')",
		"UPDATE sc SET y = s + 1")
	for q, want := range map[string]string{
		"SELECT y FROM sc ORDER BY id":                            "4 4",
		"SELECT ROUND(b * 1), ROUND(e + 0.5) FROM sc ORDER BY id": "2,2 0,4",
		"SELECT ROUND(2.5 + 0), ROUND(s + 0) FROM sc ORDER BY id": "3,4 3,2",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}

// MAKE_SET, ELT, REPEAT, EXPORT_SET and REGEXP_SUBSTR of literals give
// a string of the connection's collation, as MySQL reports it.
func TestLiteralStringFunctionCollation(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "SET NAMES utf8mb4 COLLATE utf8mb4_general_ci")
	for q, want := range map[string]string{
		"SELECT COLLATION(MAKE_SET(3, 'x', 'y')), COLLATION(ELT(1, 2.5, 'a')), COLLATION(REPEAT(2, 3))": "utf8mb4_general_ci,utf8mb4_general_ci,utf8mb4_general_ci",
		"SELECT 'a%c' REGEXP REGEXP_SUBSTR('Ab c', 'a')":                                                "true",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
