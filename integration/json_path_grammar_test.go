package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// JSON paths follow MySQL 8.4's grammar: `$.` returned the whole document
// and `$.a.`, `$**`, `$.a b` and `$.a[-1]` were accepted, while `$ .a`
// (whitespace between legs) was refused. Invalid paths are 3143 at the
// character position MySQL reports.
func TestJSONPathGrammar(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	const doc = `'{"a":[1,2,3],"b":{"a":5}}'`
	for path, want := range map[string]string{
		"a":               "3143@1",
		"":                "3143@0",
		"$.":              "3143@2",
		"$[":              "3143@2",
		"$.a[x]":          "3143@4",
		"$..a":            "3143@2",
		"$.a.":            "3143@4",
		"$[1":             "3143@3",
		"$a":              "3143@1",
		"$.a[-1]":         "3143@4",
		"$**":             "3143@3",
		"$.a b":           "3143@4",
		"$.a-b":           "3143@5",
		"$.1a":            "3143@4",
		"$[1 to 0]":       "3143@8",
		"$.a[1.5]":        "3143@6",
		"$.a[*x]":         "3143@6",
		"$.a[1 to]":       "3143@7",
		"$.a[1 TO 2]":     "3143@7",
		"$.a[1 to 2x]":    "3143@11",
		"$.a[1 to 0 ]":    "3143@10",
		"$.a.**.b":        "3143@7",
		"$ .a":            "[1 2 3]",
		"$[ 1 ]":          "NULL",
		"$.a[ last - 1 ]": "2",
		"$.a[1 to 2]":     "[2 3]",
		"$.a[01]":         "2",
		"$[*]":            "NULL",
		"$.a**[1]":        "[2]",
		"$**.a":           "[[1 2 3] 5]",
		"  $.b.a  ":       "5",
	} {
		q := "SELECT JSON_EXTRACT(" + doc + ", '" + path + "')"
		got := rowsToStr(t, db, ctx, q)
		if len(want) > 5 && want[:5] == "3143@" {
			want = "ERR:invalid JSON path: Invalid JSON path expression. The error is around character position " + want[5:] + "."
		}
		if got != want {
			t.Errorf("%q: got %s, want %s", path, got, want)
		}
	}
}
