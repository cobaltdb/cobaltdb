package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// CAST of a DATE/DATETIME/TIMESTAMP/TIME value AS JSON is the JSON value
// MySQL writes (it was 3141, invalid JSON text), and JSON_UNQUOTE returns
// text that does not end with a quote unchanged ('"abc'; it was an
// error) while an invalid quoted string is MySQL's 3141.
func TestJSONTemporalCastAndUnquote(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE tj (d DATE, dt DATETIME, dt3 DATETIME(3), t TIME)")
	mustExec(t, db, ctx, "INSERT INTO tj VALUES ('2024-01-05', '2024-01-05 10:00:00', '2024-01-05 10:00:00.5', '12:30:00')")
	for q, want := range map[string]string{
		"SELECT CAST(d AS JSON), CAST(dt AS JSON), CAST(dt3 AS JSON), CAST(t AS JSON) FROM tj":     `"2024-01-05"|"2024-01-05 10:00:00.000000"|"2024-01-05 10:00:00.500000"|"12:30:00.000000"`,
		"SELECT JSON_ARRAY(CAST(d AS JSON)), JSON_UNQUOTE(CAST(dt AS JSON)) FROM tj":               `["2024-01-05"]|2024-01-05 10:00:00.000000`,
		`SELECT JSON_UNQUOTE('"abc'), JSON_UNQUOTE('abc"'), JSON_UNQUOTE('"'), JSON_UNQUOTE('""')`: `"abc|abc"|"|`,
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	if got := rowsToStr(t, db, ctx, `SELECT JSON_UNQUOTE('"a\\qb"')`); !strings.Contains(got, `Invalid JSON text in argument 1 to function json_unquote: "Invalid escape character in string." at position 2.`) {
		t.Errorf("invalid escape: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT CAST('2024-01-05' AS JSON)"); !strings.Contains(got, "Invalid JSON text") {
		t.Errorf("CAST of date-shaped text AS JSON: %s", got)
	}
}
