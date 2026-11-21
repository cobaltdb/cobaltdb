package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestJSONPrettyLikeMySQL pins JSON_PRETTY's text to MySQL 8.4's: keys in
// MySQL's order (length, then bytes), numbers as the document holds them
// (a DECIMAL keeps its scale, text input is parsed: '2.50' is 2.5), no
// HTML escapes, and [] / {} for empty containers. json.MarshalIndent
// sorted keys alphabetically, wrote 146.50 as 146.5 and '<' as <.
func TestJSONPrettyLikeMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jp (id INT PRIMARY KEY, amt DECIMAL(10,2))")
	mustExec(t, db, ctx, "INSERT INTO jp VALUES (1, 1.50), (2, 145.00)")
	for _, c := range []struct{ q, want string }{
		{`SELECT JSON_PRETTY('{"bb":[1,2.50,{"x":"<a&b>"}],"a":{},"c":[],"e":2.0e0}')`,
			"{\n  \"a\": {},\n  \"c\": [],\n  \"e\": 2.0,\n  \"bb\": [\n    1,\n    2.5,\n    {\n      \"x\": \"<a&b>\"\n    }\n  ]\n}"},
		{"SELECT JSON_PRETTY(JSON_OBJECT('n', COUNT(*), 's', SUM(amt))) FROM jp", "{\n  \"n\": 2,\n  \"s\": 146.50\n}"},
		{"SELECT JSON_PRETTY(JSON_ARRAYAGG(amt)) FROM jp", "[\n  1.50,\n  145.00\n]"},
		{"SELECT JSON_PRETTY('[]'), JSON_PRETTY('1.10')", "[]|1.1"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %q\n want %q", c.q, got, c.want)
		}
	}
	if _, err := db.Query(ctx, `SELECT JSON_PRETTY('{"a":1')`); err == nil {
		t.Error("JSON_PRETTY of invalid JSON did not fail")
	}
}
