package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONResultTextLayout pins MySQL 8.4's text of JSON-returning
// functions in string contexts: ", " and ": " separators and MySQL's key
// order, numbers as written. The engine wrote them compactly ([1,"a"]),
// so LENGTH, MD5 and CONCAT of a JSON_ARRAY/JSON_OBJECT/JSON_ARRAYAGG
// differed from MySQL (only the wire text was rewritten).
func TestJSONResultTextLayout(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jj (v INT)")
	mustExec(t, db, ctx, "INSERT INTO jj VALUES (1), (2)")
	for q, want := range map[string]string{
		"SELECT LENGTH(JSON_ARRAY(1, 2)), CONCAT(JSON_ARRAY(1, 'a')), LENGTH(JSON_OBJECT('a', 1, 'b', 2))": `6|[1, "a"]|16`,
		"SELECT CONCAT(JSON_OBJECT('b', 1, 'a', 2)), MD5(JSON_ARRAY(1, 2))":                                `{"a": 2, "b": 1}|04cd0e0151f352e7fd414d694a604136`,
		"SELECT CONCAT(JSON_ARRAYAGG(v)), LENGTH(JSON_OBJECTAGG(v, v)) FROM jj":                            "[1, 2]|16",
		"SELECT JSON_ARRAY(1.50, 'x<y'), CONCAT(JSON_SET('{\"a\":1}', '$.b', 2))":                          `[1.50, "x<y"]|{"a": 1, "b": 2}`,
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
