package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// A joined table read whole keeps only the columns the statement reads
// (joinReadColumns), and a batch of main rows meeting many rows each is
// joined in parts (joinSplit) over a hash table built once
// (joinHashMemo). Every shape gives the rows, in order, it gives with the
// pruning off and with batching off.
func TestJoinKeptColumnsAndPartsMatchFullJoin(t *testing.T) {
	cat, _ := createCatalogWithTxnManager(t)
	exec := func(sql string) {
		t.Helper()
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(sql, err)
		}
	}
	exec("CREATE TABLE a (id INT PRIMARY KEY, g INT, n INT, s TEXT)")
	exec("CREATE TABLE b (id INT PRIMARY KEY, g INT, v INT, w TEXT, j JSON)")
	exec("CREATE TABLE c (id INT PRIMARY KEY, z INT, y TEXT)")
	var as, bs, cs []string
	for i := 1; i <= 700; i++ {
		as = append(as, fmt.Sprintf("(%d, %d, %d, 's%d')", i, i%3, i%7, i%5))
	}
	for i := 1; i <= 400; i++ {
		v := fmt.Sprint(i % 11)
		if i%13 == 0 {
			v = "NULL"
		}
		bs = append(bs, fmt.Sprintf("(%d, %d, %s, 'w%d', '{\"k\": %d}')", i, i%3, v, i%4, i%6))
	}
	for i := 1; i <= 30; i++ {
		cs = append(cs, fmt.Sprintf("(%d, %d, 'w%d')", i, i%11, i%4))
	}
	exec("INSERT INTO a VALUES " + strings.Join(as, ","))
	exec("INSERT INTO b VALUES " + strings.Join(bs, ","))
	exec("INSERT INTO c VALUES " + strings.Join(cs, ","))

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
	small := " AND a.id <= 40"
	for _, q := range []string{
		"SELECT a.id, b.v FROM a JOIN b ON b.v % 3 = a.n WHERE 1 = 1" + small,
		"SELECT * FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small,
		"SELECT b.*, a.id FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small,
		"SELECT a.id FROM a JOIN b ON b.v = a.n WHERE b.w LIKE 'w1%'" + small,
		"SELECT a.id, b.id FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small + " ORDER BY b.w, a.id, b.id",
		"SELECT b.w, COUNT(*), SUM(b.v) FROM a JOIN b ON b.v = a.n GROUP BY b.w",
		"SELECT a.s, MAX(b.v) FROM a JOIN b ON b.v % 5 = a.n GROUP BY a.s HAVING MAX(b.w) > 'w1'",
		"SELECT a.id, (SELECT COUNT(*) FROM c WHERE c.z = b.v) FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small,
		"SELECT a.id, b.id FROM a JOIN b ON b.v = a.n WHERE EXISTS (SELECT * FROM c WHERE c.y = b.w AND c.z = 3)" + small,
		"SELECT a.id, w FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small,
		"SELECT a.id, ROW_NUMBER() OVER (PARTITION BY b.w ORDER BY b.v, b.id) FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small,
		"SELECT a.id, b.id, c.id FROM a LEFT JOIN b ON b.v = a.n + 20 LEFT JOIN c ON c.z = a.n WHERE 1 = 1" + small,
		"SELECT a.id, b.id FROM a JOIN b USING (g) WHERE 1 = 1" + small,
		"SELECT a.id, COUNT(b.v), GROUP_CONCAT(b.v ORDER BY b.w, b.id) FROM a JOIN b ON b.v = a.n GROUP BY a.id",
		"SELECT a.id, b.j->'$.k' FROM a JOIN b ON b.v = a.n WHERE 1 = 1" + small,
		"SELECT COUNT(*) FROM a JOIN b ON b.g = a.g",
		"SELECT a.id, COUNT(*), MIN(b.id), MAX(b.v) FROM a JOIN b ON b.g = a.g GROUP BY a.id",
		"SELECT a.id, b.id FROM a JOIN b ON b.g = a.g LIMIT 70000",
		"SELECT a.id, b.id FROM a JOIN b ON b.g + 0 = a.g * 1 LIMIT 30000, 40",
	} {
		got := rows(q)
		restore := SetJoinColumnPruning(false)
		unpruned := rows(q)
		restore()
		restore = SetJoinBatching(false)
		unbatched := rows(q)
		restore()
		if got != unpruned {
			t.Errorf("%s: differs with every column kept", q)
		}
		if got != unbatched {
			t.Errorf("%s: differs unbatched", q)
		}
		if got == "" {
			t.Errorf("%s: no rows", q)
		}
	}

	// What is kept.
	bcols := []ColumnDef{{Name: "id"}, {Name: "g"}, {Name: "v"}, {Name: "w"}, {Name: "j"}}
	for _, c := range []struct{ sql, want string }{
		{"SELECT COUNT(*) FROM a JOIN b ON b.v % 3 = a.n", "[false false true false false]"},
		{"SELECT a.id, w FROM a JOIN b ON b.v = a.n", "[false false true true false]"},
		{"SELECT a.id FROM a JOIN b ON b.v = a.n WHERE EXISTS (SELECT * FROM c WHERE c.y = b.w)", "[false false true true false]"},
		{"SELECT * FROM a JOIN b ON b.v = a.n", "[]"},
		{"SELECT b.* FROM a JOIN b ON b.v = a.n", "[]"},
		{"SELECT a.* FROM a JOIN b ON b.v = a.n", "[false false true false false]"},
		{"SELECT a.id FROM a JOIN b USING (g)", "[]"},
	} {
		stmt, err := query.Parse(c.sql)
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(joinReadColumns(stmt.(*query.SelectStmt), "b", bcols)); got != c.want {
			t.Errorf("%s: kept %s, want %s", c.sql, got, c.want)
		}
	}
}
