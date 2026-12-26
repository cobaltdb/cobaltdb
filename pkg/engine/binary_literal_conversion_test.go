package engine

import (
	"strings"
	"testing"
)

// A binary literal (or constant binary function) compared with, NULLIF'd
// or concatenated to text whose collation wins (a character or ENUM
// column, CAST AS CHAR) is converted to the text's character set, which
// fails with MySQL's 3854 for bytes that are no UTF-8; two literals, a
// binary column or CAST AS BINARY keep the binary comparison.
func TestBinaryLiteralConvertedToWinningText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ct (s VARCHAR(5), b VARBINARY(5), e ENUM('a','b'), i INT)",
		"INSERT INTO ct VALUES ('a', 'a', 'a', 1)")
	for q, fails := range map[string]bool{
		"SELECT CAST('a' AS CHAR) = X'E282'":                                   true,
		"SELECT s = X'E282' FROM ct":                                           true,
		"SELECT X'E282' < s FROM ct":                                           true,
		"SELECT NULLIF(s, X'E282') FROM ct":                                    true,
		"SELECT CONCAT(s, X'E282') FROM ct":                                    true,
		"SELECT e = X'E282' FROM ct":                                           true,
		"SELECT s = UNHEX('E282') FROM ct":                                     true,
		"SELECT NULLIF(CAST('1.5' AS CHAR(2)), INSERT(X'E282', 0, -1, 'a%c'))": true,
		"SELECT s = X'C3A7' FROM ct":                                           false,
		"SELECT 'a' = X'E282'":                                                 false,
		"SELECT NULLIF('a', X'E282')":                                          false,
		"SELECT CONCAT('a', X'E282')":                                          false,
		"SELECT b = X'E282' FROM ct":                                           false,
		"SELECT i = X'E282' FROM ct":                                           false,
		"SELECT s = CAST(X'E282' AS BINARY) FROM ct":                           false,
		"SELECT s = X'E282' FROM ct WHERE 0":                                   false,
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if got := err != nil && strings.Contains(err.Error(), `Cannot convert string '\xE2\x82`); got != fails {
			t.Errorf("%s: error %v, want 3854 %v", q, err, fails)
		}
	}
}
