package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL normalizes a JSON column's value on write: keys ordered by length
// then bytes, the last duplicate key kept, ", " / ": " separators, escapes
// decoded and numbers normalized (1e2 is 100.0, 1.50 is 1.5, -0 is 0).
// CobaltDB kept the text as written, so equal documents written
// differently grouped and compared apart and reached clients as written
// through CTEs, UNION and CONCAT. Also: a JSON column is a JSON value under
// NOT/AND and next to a JSON operand, WHERE 0x41 reads the literal's
// number, and BETWEEN's upper bound is a predicate (x BETWEEN a AND b IN
// (...)). Expected values are MySQL 8.4's.
func TestJSONStorageCanonicalAndConditions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (id INT PRIMARY KEY, j JSON)",
		`INSERT INTO t1 VALUES (1, '{"k":1,"a":[1,2]}'), (2, NULL), (3, '[1]'), (5, '{"b":1, "a":2,"a":3}'),
			(6, '{"s":"é", "n": 1.50, "e": 1e2, "z": -0}'), (7, '{"a": [1, 2], "k": 1}')`,
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT j FROM t1 WHERE id IN (1, 5, 6) ORDER BY id":                `{"a": [1, 2], "k": 1}|{"a": 3, "b": 1}|{"e": 100.0, "n": 1.5, "s": "é", "z": 0}`,
		"SELECT COUNT(DISTINCT j) FROM t1 WHERE id IN (1, 7)":               "1",
		"SELECT CONCAT(j, '') FROM t1 WHERE id = 1":                         `{"a": [1, 2], "k": 1}`,
		`SELECT j = CAST('{"k":1,"a":[1,2]}' AS JSON) FROM t1 WHERE id = 1`: "1",
		"SELECT id, NOT j, j AND 1 FROM t1 WHERE id IN (1, 2) ORDER BY id":  "1 0 1|2 <nil> <nil>",
		"SELECT COUNT(*) FROM t1 WHERE 0x41":                                "6",
		"SELECT 0 BETWEEN 0 AND 5 IN (0), 5 BETWEEN 0 AND 9 LIKE '9'":       "1 0",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		cols := rows.Columns()
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				if b, ok := v.(bool); ok {
					v = map[bool]int{true: 1, false: 0}[b]
				}
				parts = append(parts, fmt.Sprint(v))
			}
			got = append(got, strings.Join(parts, " "))
		}
		rows.Close()
		if strings.Join(got, "|") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, "|"), want)
		}
	}
}

// TestCastAsJSONIsCanonical pins MySQL 8.4's text of CAST(text AS JSON):
// the document as MySQL holds it (doubles shortest with ".0", keys
// ordered), as a JSON column stores it; the text was returned as written.
func TestCastAsJSONIsCanonical(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	q := `SELECT CAST('[1.50, 2e1, 3.0]' AS JSON), CAST('{"b":1,"a":[1.0]}' AS JSON), CAST('"x"' AS JSON)`
	if got, want := rowsToStr(t, db, ctx, q), `[1.5, 20.0, 3.0]|{"a": [1.0], "b": 1}|"x"`; got != want {
		t.Errorf("%s = %s, want %s", q, got, want)
	}
}

// TestJSONBigIntegersStayExact pins MySQL 8.4's JSON integers past 2^53:
// a JSON column keeps 12345678901234567890 (UNSIGNED INTEGER) and
// 9007199254740993, and JSON_EXTRACT returns them exactly; they were
// stored and extracted as doubles (1.2345678901234567e19).
func TestJSONBigIntegersStayExact(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jb (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO jb VALUES (1, '{"n": 12345678901234567890, "m": 9007199254740993, "f": 0.1}')`)
	for q, want := range map[string]string{
		"SELECT j FROM jb": `{"f": 0.1, "m": 9007199254740993, "n": 12345678901234567890}`,
		"SELECT j->'$.n', j->'$.m', j->>'$.n' FROM jb":             "12345678901234567890|9007199254740993|12345678901234567890",
		"SELECT JSON_TYPE(j->'$.n'), JSON_TYPE(j->'$.m') FROM jb":  "UNSIGNED INTEGER|INTEGER",
		"SELECT CONCAT('', JSON_EXTRACT(j, '$.n', '$.m')) FROM jb": "[12345678901234567890, 9007199254740993]",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
