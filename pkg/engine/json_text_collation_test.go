package engine

import "testing"

// COLLATION() of a JSON value's text is MySQL 8.4's: JSON_UNQUOTE and
// ->> are utf8mb4_bin, JSON_VALUE utf8mb4_0900_bin, and comparisons with
// literals stay byte-wise.
func TestJSONTextCollations(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE jc (j JSON, s VARCHAR(10))", `INSERT INTO jc VALUES ('{"k": "a"}', 'A')`)
	got := queryRowsText(t, db, ctx, `SELECT COLLATION(j->>'$.k'), COLLATION(JSON_UNQUOTE('"a"')), COLLATION(JSON_VALUE(j, '$.k')), COLLATION(UPPER(j->>'$.k')), j->>'$.k' = 'A', JSON_VALUE(j, '$.k') = 'A' FROM jc`)
	if want := "utf8mb4_bin,utf8mb4_bin,utf8mb4_0900_bin,utf8mb4_bin,false,false"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
