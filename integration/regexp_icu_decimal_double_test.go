package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestICURegexpClassesDerivedDecimalDouble pins MySQL 8.4's results for
// three gaps: ICU regexp classes are Unicode ([[:alpha:]] and \w match
// 'ç' and 'ğ', [[:digit:]] Arabic-Indic digits, [[:punct:]] no symbols);
// a DECIMAL column read through a derived table keeps its scale in JSON;
// and a DOUBLE with an exact DECIMAL is a DOUBLE.
func TestICURegexpClassesDerivedDecimalDouble(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE e3 (id INT PRIMARY KEY, amount DECIMAL(9,2), b DOUBLE, c DECIMAL(20,6), s VARCHAR(20))")
	mustExec(t, db, ctx, "INSERT INTO e3 VALUES (1, 10, 1e300, 12345678901234.123456, 'çağrı'), (2, 7.5, 0.5, 1.000001, 'naïve 2')")
	for _, c := range []struct{ q, want string }{
		{`SELECT s REGEXP '^[[:alpha:]]+$', s REGEXP '^[[:alpha:][:space:][:digit:]]+$', s REGEXP '^\\w+$', REGEXP_REPLACE(s, '\\w', '_') FROM e3 ORDER BY id`, "true|true|true|_____;false|true|false|_____ _"},
		{`SELECT '$+!' REGEXP '^[[:punct:]]+$', REGEXP_SUBSTR('x ٣٤ y', '[[:digit:]]+'), REGEXP_SUBSTR('ab12', '\\d+'), 'a]' REGEXP '[]a]+'`, "false|٣٤|12|true"},
		{"SELECT JSON_OBJECT('a', amount) FROM (SELECT * FROM e3) x ORDER BY id", `{"a": 10.00};{"a": 7.50}`},
		{"SELECT JSON_ARRAYAGG(amount) FROM (SELECT id, amount FROM e3 ORDER BY id) x", "[10.00, 7.50]"},
		{"SELECT b + c = 1e300, c - b = -1e300, c * 2e0 = 24691357802468.246, b + c = 1.500001 FROM e3 ORDER BY id", "true|true|true|false;false|false|false|true"},
	} {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.q, got, c.want)
		}
	}
}
