package protocol

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLStatementShapeErrors pins MySQL 8.4's codes for calls and
// clauses it refuses before running anything: a native function with the
// wrong argument count is 1582 (ABS(1, 2) returned 1, the extra argument
// ignored), one its grammar spells out (LEFT, IF, NOW) 1064, an unknown
// CAST type and LIMIT 'a' 1064 (the CAST returned its operand, the LIMIT
// failed when run with 1105), a two-column IN/ANY subquery 1241 (1105)
// a malformed UUID_TO_BIN argument 1411 and an unknown regexp match type
// 1210.
func TestMySQLStatementShapeErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE er (id INT PRIMARY KEY, v INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO er VALUES (1, 1)"); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]uint16{
		"SELECT ABS(1, 2)":           1582,
		"SELECT LPAD('a', 5)":        1582,
		"SELECT PI(1)":               1582,
		"SELECT ATAN(1, 2, 3)":       1582,
		"SELECT LEFT('abc')":         1064,
		"SELECT IF(1, 2)":            1064,
		"SELECT NOW(1, 2)":           1064,
		"SELECT CAST(1 AS INTEGERX)": 1064,
		"SELECT * FROM er LIMIT 'a'": 1064,
		"SELECT 1 FROM er WHERE v IN (SELECT id, v FROM er)":    1241,
		"SELECT 1 FROM er WHERE v > ANY (SELECT id, v FROM er)": 1241,
		"SELECT ROUND(1, 2, 3)":                                 1582,
		"SELECT CONCAT()":                                       1582,
		"SELECT LOCATE('a', 'b', 1, 2)":                         1582,
		"SELECT LOG(1, 2, 3)":                                   1064,
		"SELECT USER(1)":                                        1064,
		"SELECT REGEXP_LIKE('a', 'A', 'x')":                     1210,
		"SELECT UUID_TO_BIN('x')":                               1411,
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			rows.Close()
		}
		if err == nil {
			t.Errorf("%s: no error, want %d", q, want)
			continue
		}
		if got := mysqlErrorCode(err); got != want {
			t.Errorf("%s: code %d (%v), want %d", q, got, err, want)
		}
	}
	for _, q := range []string{"SELECT ATAN(1, 2)", "SELECT RAND(1) IS NOT NULL", "SELECT NOW(3) IS NOT NULL", "SELECT CAST(1 AS INTEGER), CAST('2' AS UNSIGNED INT)", "SELECT REGEXP_INSTR('abc', 'c', '2')", "SELECT LOG(2, 8), ROUND(1.5), CONCAT('a'), FORMAT(1, 2, 'de_DE')"} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		rows.Close()
	}
}
