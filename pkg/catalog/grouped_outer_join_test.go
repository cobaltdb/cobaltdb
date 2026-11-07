package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// Grouped and aggregate joins ran their own join loop, which hashed INNER
// joins only, so an outer join evaluated its ON for every pair of rows:
// the anti-join `SELECT COUNT(*) FROM c LEFT JOIN o ON o.cid = c.id WHERE
// o.id IS NULL` took 10 s at 25,000 orders. They now share
// executeJoinPass, whose hash join serves LEFT, RIGHT and FULL joins,
// and an ON of an equality AND other conditions (soft deletes, filtered
// relations), which also fell to the nested loop: 49 s at 40,000 orders,
// and `alias.col = <expression of the left tables>` (`o2.id = o.id + 1`:
// 27 s at 10,000).
// Results match MySQL 8.4 (FULL JOIN: the LEFT and RIGHT counts combined).
func TestGroupedOuterJoinsUseHashJoin(t *testing.T) {
	cat, _ := createCatalogWithTxnManager(t)
	exec := func(sql string) {
		t.Helper()
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	exec("CREATE TABLE c (id INT PRIMARY KEY, region TEXT)")
	exec("CREATE TABLE o (id INT PRIMARY KEY, cid INT, amount INT)")
	exec("CREATE TABLE e (id INT PRIMARY KEY, cid INT, x TEXT)")
	var cs, os []string
	for i := 1; i <= 200; i++ {
		cs = append(cs, fmt.Sprintf("(%d, 'r%d')", i, i%3))
	}
	for i := 1; i <= 600; i++ {
		cid := "NULL"
		switch {
		case i%10 == 0: // no such customer: unmatched on the right
			cid = fmt.Sprint(1000 + i)
		case i%10 != 5: // i%10 == 5: NULL cid
			cid = fmt.Sprint(i%150 + 1) // 120 customers; 151..200 and 30 others have none
		}
		os = append(os, fmt.Sprintf("(%d, %s, %d)", i, cid, i%7))
	}
	exec("INSERT INTO c VALUES " + strings.Join(cs, ","))
	exec("INSERT INTO o VALUES " + strings.Join(os, ","))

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
	before := cat.nestedJoinPairs.Load()
	for _, c := range []struct{ sql, want string }{
		{"SELECT COUNT(*) FROM c LEFT JOIN o ON o.cid = c.id WHERE o.id IS NULL", "80"},
		{"SELECT COUNT(*) FROM c LEFT JOIN o ON c.id = o.cid", "560"},
		{"SELECT c.region, COUNT(o.id) FROM c LEFT JOIN o ON o.cid = c.id GROUP BY c.region ORDER BY c.region",
			"r0160|r1160|r2160"},
		{"SELECT COUNT(*), COUNT(c.id) FROM c RIGHT JOIN o ON o.cid = c.id", "600 480"},
		{"SELECT COUNT(*) FROM c RIGHT JOIN o ON o.cid = c.id WHERE c.id IS NULL", "120"},
		{"SELECT COUNT(*), COUNT(c.id), COUNT(o.id) FROM c FULL OUTER JOIN o ON o.cid = c.id", "680 560 600"},
		{"SELECT o.amount, COUNT(*) FROM c RIGHT JOIN o ON o.cid = c.id WHERE c.id IS NULL GROUP BY o.amount ORDER BY o.amount LIMIT 2",
			"0 17|1 17"},
		// No right rows: every left row, with NULL for the right table.
		{"SELECT COUNT(*), COUNT(e.id), MAX(e.x) FROM c LEFT JOIN e ON e.cid = c.id", "200 0 <nil>"},
		{"SELECT c.id, e.x FROM c LEFT JOIN e ON e.cid = c.id WHERE c.id <= 2 ORDER BY c.id", "1 <nil>|2 <nil>"},
		{"SELECT c.id, e.x, e.id FROM c LEFT JOIN e ON e.cid = c.id ORDER BY c.id DESC LIMIT 1", "200 <nil> <nil>"},
		// ON an equality AND more: hashed on the equality, the whole ON
		// evaluated on each pair it finds.
		{"SELECT COUNT(*) FROM c LEFT JOIN o ON o.cid = c.id AND o.amount > 3", "285"},
		{"SELECT COUNT(*), COUNT(o.id) FROM c LEFT JOIN o ON o.cid = c.id AND o.amount > 3 WHERE c.region = 'r1'", "96 69"},
		{"SELECT c.id, o.id FROM c JOIN o ON c.id = o.cid AND o.amount = 6 AND c.region = 'r0' ORDER BY o.id LIMIT 3", "42 41|63 62|84 83"},
		{"SELECT COUNT(*), COUNT(c.id) FROM c RIGHT JOIN o ON o.cid = c.id AND c.region = 'r2'", "600 160"},
		{"SELECT COUNT(*), COUNT(o.id) FROM c LEFT JOIN o ON c.region = 'r0' AND o.cid = c.id", "320 160"},
		{"SELECT COUNT(*), COUNT(o.id) FROM c LEFT JOIN o ON o.cid = c.id AND o.amount IS NULL", "200 0"},
		{"SELECT c.region, COUNT(o.id), SUM(o.amount) FROM c LEFT JOIN o ON o.cid = c.id AND o.amount BETWEEN 2 AND 4 GROUP BY c.region ORDER BY c.region",
			"r070 211|r168 203|r269 207"},
		// alias.col = <expression of the left tables>: hashed by the
		// expression's value per left row.
		{"SELECT COUNT(*) FROM o JOIN o o2 ON o2.id = o.id + 1", "599"},
		{"SELECT COUNT(*), COUNT(o2.id) FROM o LEFT JOIN o o2 ON o2.id = o.id * 2", "600 300"},
		{"SELECT COUNT(*) FROM o JOIN c ON c.region = CONCAT('r', o.amount)", "17134"},
		{"SELECT COUNT(*), COUNT(o.id) FROM o RIGHT JOIN c ON c.id = o.cid + 100", "440 320"},
		{"SELECT COUNT(*) FROM o JOIN o o2 ON o2.id = -o.id", "0"},
		{"SELECT SUM(o2.amount) FROM o JOIN o o2 ON o2.id = o.id + 1 AND o2.amount > o.amount", "1799"},
		{"SELECT c.region, COUNT(o2.id) FROM c JOIN o ON o.cid = c.id LEFT JOIN o o2 ON o2.id = o.id + 300 GROUP BY c.region ORDER BY c.region",
			"r080|r180|r280"},
	} {
		if got := rows(c.sql); got != c.want {
			t.Errorf("%s\n got %q\nwant %q", c.sql, got, c.want)
		}
	}
	if pairs := cat.nestedJoinPairs.Load() - before; pairs != 0 {
		t.Errorf("equality outer joins evaluated %d row pairs in nested loops; want hash joins", pairs)
	}
}
