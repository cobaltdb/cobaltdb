package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// An ON equality between an expression of the joined table and one of the
// left tables (`t.id % 1000 = t2.id`) ran the nested loop: 598 s for
// 1,000 x 1,000,000 rows. It is now a hash join keyed by both values; its
// rows, in order, match the nested loop's (the same condition OR'ed with
// a false one, which no hash join takes), outer joins and mixed text and
// number values included.
func TestExpressionPairEqualityJoinIsHashed(t *testing.T) {
	cat, _ := createCatalogWithTxnManager(t)
	exec := func(sql string) {
		t.Helper()
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	exec("CREATE TABLE a (id INT PRIMARY KEY, n INT, s TEXT COLLATE utf8mb4_general_ci)")
	exec("CREATE TABLE b (id INT PRIMARY KEY, m INT, w TEXT COLLATE utf8mb4_general_ci)")
	var as, bs []string
	for i := 1; i <= 60; i++ {
		n := fmt.Sprint(i % 9)
		if i%11 == 0 {
			n = "NULL"
		}
		as = append(as, fmt.Sprintf("(%d, %s, '%s')", i, n, []string{"Ab", "x1", "3abc", "cd"}[i%4]))
	}
	for i := 1; i <= 90; i++ {
		m := fmt.Sprint(i % 13)
		if i%17 == 0 {
			m = "NULL"
		}
		bs = append(bs, fmt.Sprintf("(%d, %s, '%s')", i, m, []string{"aB", "X", "3", "CD", "zz"}[i%5]))
	}
	exec("INSERT INTO a VALUES " + strings.Join(as, ","))
	exec("INSERT INTO b VALUES " + strings.Join(bs, ","))

	rows := func(sql string) string {
		t.Helper()
		parsed, err := query.Parse(sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		_, res, err := cat.Select(parsed.(*query.SelectStmt), nil)
		if err != nil {
			t.Fatal(sql, err)
		}
		var out []string
		for _, r := range res {
			out = append(out, fmt.Sprint(r...))
		}
		return strings.Join(out, "|")
	}
	for _, c := range []struct{ join, on string }{
		{"JOIN", "b.m % 5 = a.n"},
		{"JOIN", "a.n + 1 = b.id % 7"},
		{"LEFT JOIN", "b.m * 2 = a.n + a.n"},
		{"RIGHT JOIN", "b.id % 9 = a.id % 4"},
		{"JOIN", "LOWER(b.w) = LOWER(a.s)"},
		{"JOIN", "CONCAT(b.w, '') = a.s"},            // folded: 'aB' = 'Ab'
		{"JOIN", "CONCAT(b.w, 'abc') = a.n + 0"},     // text against numbers
		{"LEFT JOIN", "b.m % 4 = a.s AND b.id < 40"}, // number against text, residual
	} {
		hashed := fmt.Sprintf("SELECT a.id, b.id FROM a %s b ON %s", c.join, c.on)
		nested := fmt.Sprintf("SELECT a.id, b.id FROM a %s b ON (%s) OR 1 = 0", c.join, c.on)
		before := cat.nestedJoinPairs.Load()
		got := rows(hashed)
		if pairs := cat.nestedJoinPairs.Load() - before; pairs != 0 {
			t.Errorf("%s: %d nested-loop pairs", hashed, pairs)
		}
		want := rows(nested)
		if cat.nestedJoinPairs.Load() == before {
			t.Fatalf("%s: the reference query did not run the nested loop", nested)
		}
		if got != want {
			t.Errorf("%s:\n got %s\nwant %s", hashed, got, want)
		}
		if got == "" {
			t.Errorf("%s: no rows", hashed)
		}
	}
}
