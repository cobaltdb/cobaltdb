package integration

import "testing"

// $[0] of a scalar JSON null is that null, a JSON value rather than SQL
// NULL, as in MySQL 8.4: JSON_EXTRACT('null', '$[0]') IS NULL is false.
func TestJSONExtractIndexOfScalarNull(t *testing.T) {
	db, ctx := p2db(t)
	got := rowsToStr(t, db, ctx, `SELECT JSON_EXTRACT('null', '$[0]') IS NULL, JSON_EXTRACT('null', '$[1]') IS NULL,
		JSON_EXTRACT('{"a": null}', '$.a[0]') IS NULL, JSON_MERGE_PRESERVE('[1]', JSON_EXTRACT('null', '$[0]'))`)
	if got != "false|true|false|[1, null]" {
		t.Fatalf("got %q", got)
	}
}
