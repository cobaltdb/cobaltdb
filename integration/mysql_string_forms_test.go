package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL forms that failed: TRIM(LEADING/TRAILING/BOTH x FROM s) and
// SUBSTRING(s FROM n FOR m) were parse errors, ADDDATE/SUBDATE and MID
// unknown functions, and JSON_TYPE answered in lower case ('array', and
// 'number' for both 1 and 1.5). Expected values are MySQL 8.4's.
func TestMySQLStringAndDateForms(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, tc := range []struct{ sql, want string }{
		{"SELECT ADDDATE('2024-01-31', 1), SUBDATE('2024-03-01', INTERVAL 1 MONTH), ADDDATE('2024-01-31', INTERVAL 1 DAY)",
			"2024-02-01|2024-02-01|2024-02-01"},
		{"SELECT TRIM('  x  '), TRIM(LEADING 'x' FROM 'xxaxx'), TRIM(BOTH 'x' FROM 'xxaxx'), TRIM(TRAILING 'xy' FROM 'axyxy'), TRIM('a' FROM 'aba'), TRIM(LEADING FROM '  a ')",
			"x|axx|a|a|b|a "},
		{"SELECT SUBSTRING('hello', 2), SUBSTRING('hello', -3, 2), SUBSTR('hello' FROM 2 FOR 3), SUBSTRING('hello' FROM 3), MID('hello', 2, 2)",
			"ello|ll|ell|llo|el"},
		{`SELECT JSON_TYPE('[1]'), JSON_TYPE('1'), JSON_TYPE('1.5'), JSON_TYPE(JSON_EXTRACT('{"a":2}', '$.a')), JSON_TYPE('"s"'), JSON_TYPE('true'), JSON_TYPE('null'), JSON_TYPE(NULL)`,
			"ARRAY|INTEGER|DOUBLE|INTEGER|STRING|BOOLEAN|NULL|NULL"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s\n got  %q\n want %q", tc.sql, got, tc.want)
		}
	}
}
