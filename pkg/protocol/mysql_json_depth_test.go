package protocol

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// JSON text nested past MySQL's depth of 100 is 3157 wherever it is
// parsed: JSON functions (JSON_VALID too), CAST AS JSON and JSON columns.
// Scalars and brackets inside strings do not count.
func TestJSONDocumentDepthLimit(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	nested := func(n int) string { return strings.Repeat("[", n) + strings.Repeat("]", n) }
	if _, err := db.Exec(ctx, "CREATE TABLE jdl (j JSON)"); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"SELECT JSON_VALID('" + nested(101) + "')",
		"SELECT JSON_VALID('" + strings.Repeat("[", 101) + "')",
		"SELECT JSON_TYPE('" + nested(101) + "')",
		"SELECT CAST('" + nested(101) + "' AS JSON)",
		"SELECT JSON_EXTRACT('" + strings.Repeat(`{"a":`, 100) + "{}" + strings.Repeat("}", 100) + "', '$.a')",
		"INSERT INTO jdl VALUES ('" + nested(101) + "')",
	} {
		var err error
		if strings.HasPrefix(q, "INSERT") {
			_, err = db.Exec(ctx, q)
		} else if rows, qerr := db.Query(ctx, q); qerr == nil {
			rows.Close()
		} else {
			err = qerr
		}
		if err == nil {
			t.Errorf("%.60s: no error", q)
			continue
		}
		if code, msg := mysqlErrorText(err, ""); code != 3157 || msg != "The JSON document exceeds the maximum depth." {
			t.Errorf("%.60s: %d %q", q, code, msg)
		}
	}
	for _, q := range []string{
		"SELECT JSON_DEPTH('" + nested(100) + "')",
		"SELECT JSON_VALID('" + strings.Repeat("[", 100) + "1" + strings.Repeat("]", 100) + "')",
		`SELECT JSON_VALID('["` + strings.Repeat("[", 200) + `"]')`,
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%.60s: %v", q, err)
			continue
		}
		rows.Close()
	}
	if _, err := db.Exec(ctx, "INSERT INTO jdl VALUES ('"+nested(100)+"')"); err != nil {
		t.Errorf("depth 100: %v", err)
	}
}
