package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL's LIKE escapes with a backslash by default, and its string
// literals keep \% and \_ as two characters so LIKE can see them. CobaltDB
// had no default escape and read '\%' as '%', so LIKE '%\%%' matched every
// row and a bound pattern escaped by the ORM (Django's contains('%') sends
// '%\%%') matched too much. Also from diffing with MySQL 8.4: -NULL failed
// instead of giving NULL, REGEXP_LIKE ignored its match type,
// REGEXP_REPLACE turned NULL into an empty string, and EXTRACT rejected
// composite units
// (YEAR_MONTH, DAY_SECOND, ...). Expected values are MySQL's.
func TestLikeEscapeAndFunctionEdges(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE r (id INT PRIMARY KEY, s VARCHAR(30))",
		`INSERT INTO r VALUES (1, '100%_done'), (2, 'a_b'), (3, 'abc123'), (4, NULL), (5, 'axb')`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	row := func(sql string, args ...interface{}) string {
		t.Helper()
		rows, err := db.Query(ctx, sql, args...)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				if b, ok := v.(bool); ok {
					v = 0
					if b {
						v = 1
					}
				}
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	for _, c := range []struct {
		sql  string
		args []interface{}
		want string
	}{
		{`SELECT id FROM r WHERE s LIKE '%\%%' ORDER BY id`, nil, "1"},
		{`SELECT id FROM r WHERE s LIKE 'a\_b' ORDER BY id`, nil, "2"},
		{`SELECT id FROM r WHERE s LIKE ? ORDER BY id`, []interface{}{`%\%%`}, "1"},
		{`SELECT id FROM r WHERE s LIKE ? ORDER BY id`, []interface{}{`a\_b`}, "2"},
		{`SELECT id FROM r WHERE s LIKE 'a_b' ORDER BY id`, nil, "2|5"},
		{`SELECT '\%', LENGTH('\_'), '100%' LIKE '100\%', '1000' LIKE '100\%', 'a\\b' LIKE 'a\\\\b', 'a_b' LIKE 'a|_b' ESCAPE '|', 'a\\b' LIKE 'a\\b' ESCAPE ''`, nil,
			`\% 2 1 0 1 1 1`},
		{`SELECT -NULL, REGEXP_LIKE('ABC', 'abc', 'i'), REGEXP_LIKE('ABC', 'abc', 'c'), REGEXP_REPLACE(NULL, 'a', 'b'), REGEXP_REPLACE('aXa', 'a', 'b')`, nil,
			"<nil> 1 0 <nil> bXb"},
		{`SELECT EXTRACT(YEAR_MONTH FROM '2024-07-04'), EXTRACT(DAY_HOUR FROM '2024-07-04 09:05:03'), EXTRACT(DAY_MINUTE FROM '2024-07-04 09:05:03'), EXTRACT(DAY_SECOND FROM '2024-07-04 09:05:03'), EXTRACT(HOUR_MINUTE FROM '2024-07-04 09:05:03'), EXTRACT(HOUR_SECOND FROM '09:05:03'), EXTRACT(MINUTE_SECOND FROM '2024-07-04 09:05:03')`, nil,
			"202407 409 40905 4090503 905 90503 503"},
	} {
		if got := row(c.sql, c.args...); got != c.want {
			t.Errorf("%s %v\n got %s\nwant %s", c.sql, c.args, got, c.want)
		}
	}
}
