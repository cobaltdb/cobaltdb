package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// The join projection evaluated an expression column as stmt.Columns[i],
// but i indexes the star-expanded select list: in `SELECT r.*, r.c + 100
// AS e, 10, 20, 30 FROM r JOIN x ...` e read the last item (30). Moodle's
// capability checks (`SELECT rc.*, CASE WHEN EXISTS(...) END AS
// entryexists, x.id AS ctxid, ... FROM mdl_role_capabilities rc JOIN
// mdl_context x ...`) got a context column as their flag.
func TestStarThenExpressionsInJoin(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE r (id INT PRIMARY KEY, c INT, g INT, cap VARCHAR(9))",
		"CREATE TABLE x (id INT PRIMARY KEY, p VARCHAR(9))",
		"INSERT INTO r VALUES (1,1,3,'a'),(3,1,3,'b'),(4,2,5,'a')",
		"INSERT INTO x VALUES (1,'/1'),(2,'/2')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	check := func(q, want string) {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		n := len(rows.Columns())
		for rows.Next() {
			vals := make([]interface{}, n)
			ptrs := make([]interface{}, n)
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, n)
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		if got := strings.Join(out, ";"); got != want {
			t.Errorf("%s =\n %q\nwant %q", q, got, want)
		}
	}
	check("SELECT r.*, r.c + 100 AS e, 10 AS a1, 20 AS a2, 30 AS a3 FROM r JOIN x ON x.id = r.c WHERE r.id = 1",
		"1|1|3|a|101|10|20|30")
	check("SELECT r.*, CASE WHEN EXISTS(SELECT 1 FROM r r2 WHERE r2.cap = 'b' AND r2.c = r.c) THEN 1 ELSE 0 END AS e, "+
		"x.id AS ctxid, x.p AS ctxpath, 1, 2, 3 FROM r JOIN x ON x.id = r.c WHERE r.cap = 'a' ORDER BY r.id",
		"1|1|3|a|1|1|/1|1|2|3;4|2|5|a|0|2|/2|1|2|3")
	check("SELECT r.*, COUNT(*), MAX(x.p), 5, 6, 7 FROM r JOIN x ON x.id = r.c GROUP BY r.id ORDER BY r.id",
		"1|1|3|a|1|/1|5|6|7;3|1|3|b|1|/1|5|6|7;4|2|5|a|1|/2|5|6|7")
}
