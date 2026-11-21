package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONCastAndStrToDateZeroParts pins MySQL 8.4's results (sql_mode
// without NO_ZERO_IN_DATE, CobaltDB's default): a JSON null, array or
// object cast to a number is 0 (it was the JSON text), JSON values in
// arithmetic are DOUBLEs (JSON_SET of j + 1 writes 4.0), and STR_TO_DATE
// fills a month or day the format lacks with 0 (it was 1).
func TestJSONCastAndStrToDateZeroParts(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{`SELECT CAST(JSON_EXTRACT('{"a":null}','$.a') AS SIGNED), CAST(JSON_EXTRACT('{"a":[1]}','$.a') AS SIGNED), CAST(JSON_EXTRACT('{"a":"7"}','$.a') AS SIGNED), CAST(JSON_EXTRACT('{"a":{"b":1}}','$.a') AS SIGNED)`, "0|0|7|0"},
		{`SELECT JSON_SET('{}', '$.x', JSON_EXTRACT('{"a":3}','$.a') + 1), JSON_ARRAY(JSON_EXTRACT('[7]','$[0]') - 7)`, `{"x": 4.0}|[0.0]`},
		{`SELECT ROUND(JSON_EXTRACT('{"a":2.5}','$.a'))`, "2"},
		{"SELECT STR_TO_DATE('12', '%m'), STR_TO_DATE('2024-05', '%Y-%m'), STR_TO_DATE('15', '%d'), STR_TO_DATE('2024-05 10', '%Y-%m %H'), STR_TO_DATE('2024-13', '%Y-%m')", "0000-12-00|2024-05-00|0000-00-15|2024-05-00 10:00:00|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
