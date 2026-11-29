package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Join reads screen each table by the conditions over it alone
// (catalog_join_pushdown.go) and read the main table in batches
// (catalog_join_batch.go) instead of holding every row, and grouped joins
// fold the batches into their groups (catalog_join_group_stream.go);
// results, row order and warnings must be those of the single unscreened
// pass.
func TestJoinPushdownMatchesUnscreenedJoin(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE jp_a (id INT PRIMARY KEY, v INT, g INT, h VARCHAR(10) COLLATE utf8mb4_general_ci)")
	mustExec(t, db, sess, "CREATE TABLE jp_b (id INT PRIMARY KEY, av INT, s VARCHAR(10), n INT, flag INT, bh VARCHAR(10) COLLATE utf8mb4_general_ci)")
	mustExec(t, db, sess, "CREATE TABLE jp_c (id INT PRIMARY KEY, aid INT, w INT, KEY (aid))")
	insert := func(table string, n int, row func(i int) string) {
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", table)
		for i := 1; i <= n; i++ {
			if i > 1 {
				sb.WriteString(",")
			}
			sb.WriteString(row(i))
		}
		mustExec(t, db, sess, sb.String())
	}
	hs := []string{"'a'", "'A'", "'b'", "NULL", "'ab'"}
	ss := []string{"'5'", "'abc'", "'7x'", "NULL", "'1.5'", "'2'"}
	insert("jp_a", 9000, func(i int) string {
		return fmt.Sprintf("(%d,%d,%d,%s)", i, i%400, i%11, hs[i%len(hs)])
	})
	insert("jp_b", 2000, func(i int) string {
		n := "NULL"
		if i%4 != 0 {
			n = fmt.Sprint(i % 9)
		}
		return fmt.Sprintf("(%d,%d,%s,%s,%d,%s)", i, (i*7)%450, ss[i%len(ss)], n, i%2, hs[(i/3)%len(hs)])
	})
	insert("jp_c", 1500, func(i int) string {
		return fmt.Sprintf("(%d,%d,%d)", i, (i*13)%3200, i%5)
	})
	queries := []string{
		"SELECT a.id, b.id FROM jp_a a JOIN jp_b b ON b.av = a.v WHERE a.g < 5 AND b.s > 3",
		"SELECT a.id, b.id, b.n FROM jp_a a LEFT JOIN jp_b b ON b.av = a.v AND b.flag = 1 WHERE a.id % 7 = 0",
		"SELECT a.id FROM jp_a a LEFT JOIN jp_b b ON b.av = a.v AND b.n > 4 WHERE b.id IS NULL AND a.g = 2",
		"SELECT a.id, b.id FROM jp_a a, jp_b b WHERE a.v = b.av AND b.bh = 'A' AND a.h = 'ab'",
		"SELECT a.g, COUNT(*), SUM(b.n), MAX(b.s) FROM jp_a a JOIN jp_b b ON b.av = a.v WHERE b.n IS NOT NULL AND a.h LIKE 'a%' GROUP BY a.g ORDER BY a.g",
		"SELECT COUNT(*), SUM(n) FROM jp_a JOIN jp_b ON av = v WHERE g = 3 AND flag = 0",
		"SELECT COUNT(*) FROM jp_a a JOIN jp_b b ON b.av = a.v WHERE b.n / 0 = 1 OR a.g = 1",
		"SELECT a.id, b.id, c.id FROM jp_a a JOIN jp_b b ON b.av = a.v JOIN jp_c c ON c.aid = a.id WHERE c.w = 2 AND b.flag = 1 AND a.g > 6",
		"SELECT a.id, c.w FROM jp_a a LEFT JOIN jp_c c ON c.aid = a.id AND c.w < 2 WHERE a.v BETWEEN 10 AND 20",
		"SELECT b.id, a.id FROM jp_a a RIGHT JOIN jp_b b ON b.av = a.v AND a.g = 1 WHERE b.id < 300",
		"SELECT a.id, b.id FROM jp_a a JOIN jp_b b ON LEFT(b.s, 1) = LEFT(a.h, 1) WHERE b.n = 1 AND a.id < 200 AND CAST(b.s AS SIGNED) > 0",
		"SELECT a.id, b.id, b.s FROM jp_a a JOIN jp_b b ON b.av = a.v WHERE b.s > 1 LIMIT 7 OFFSET 4000",
		"SELECT a.id, c.id FROM jp_a a LEFT JOIN jp_c c ON c.aid = a.id LIMIT 5000",
		"SELECT a.id, c.id FROM jp_a a JOIN jp_c c ON c.id = a.v + 1 JOIN jp_b b ON b.id = c.aid WHERE a.id > 4000",
		"SELECT COUNT(*) FROM jp_a a CROSS JOIN jp_c c WHERE c.id < 3 AND a.id < 900",
		"SELECT a.h, COUNT(*), SUM(c.w) FROM jp_a a JOIN jp_c c ON c.aid = a.id GROUP BY a.h ORDER BY a.h",
		"SELECT b.bh, MIN(a.h), MAX(a.h), COUNT(b.n), AVG(b.n), SUM(a.v / 3) FROM jp_a a JOIN jp_b b ON b.av = a.v GROUP BY b.bh HAVING COUNT(*) > 10 ORDER BY b.bh",
		"SELECT a.g % 3 AS m, b.flag, COUNT(*), SUM(b.n * 1.5), MIN(b.s), AVG(a.v) FROM jp_a a LEFT JOIN jp_b b ON b.av = a.v GROUP BY m, b.flag",
		"SELECT a.g, SUM(b.n / (a.g - 3)), COUNT(DISTINCT b.n) FROM jp_a a JOIN jp_b b ON b.av = a.v GROUP BY a.g",
		"SELECT a.g, SUM(b.n / (a.g - 3)), MAX(b.n) FROM jp_a a JOIN jp_b b ON b.av = a.v GROUP BY a.g",
		"SELECT a.h, COUNT(*) FROM jp_a a JOIN jp_c c ON c.aid = a.id WHERE c.w > 5 GROUP BY a.h",
		"SELECT COUNT(*), SUM(c.w), MAX(a.h) FROM jp_a a JOIN jp_c c ON c.aid = a.id WHERE c.w > 5",
		"SELECT a.*, COUNT(*), MAX(b.id) FROM jp_a a JOIN jp_b b ON b.av = a.v WHERE a.id < 300 GROUP BY a.id",
		"SELECT UPPER(b.bh) AS u, COUNT(*) AS n FROM jp_a a, jp_b b WHERE b.av = a.v AND a.g > 4 GROUP BY u ORDER BY n DESC, u",
		"SELECT a.g, GROUP_CONCAT(b.id), COUNT(DISTINCT b.s), SUM(DISTINCT b.n) FROM jp_a a JOIN jp_b b ON b.av = a.v WHERE a.id < 2000 GROUP BY a.g",
		"SELECT COUNT(DISTINCT a.h), COUNT(DISTINCT b.bh), GROUP_CONCAT(c.w SEPARATOR '') FROM jp_a a JOIN jp_c c ON c.aid = a.id JOIN jp_b b ON b.av = a.v WHERE a.id < 3000",
	}
	run := func() []string {
		var out []string
		for _, q := range queries {
			out = append(out, rowsToStr(t, db, sess, q), rowsToStr(t, db, sess, "SHOW WARNINGS"))
		}
		mustExec(t, db, sess, "BEGIN")
		mustExec(t, db, sess, "UPDATE jp_a SET g = 3, v = 7 WHERE id % 50 = 0")
		mustExec(t, db, sess, "DELETE FROM jp_b WHERE id % 13 = 0")
		mustExec(t, db, sess, "UPDATE jp_b SET flag = 0, av = 7 WHERE id % 10 = 1")
		mustExec(t, db, sess, "INSERT INTO jp_a VALUES (95000, 7, 3, 'a'), (0, 7, 3, 'b')")
		mustExec(t, db, sess, "INSERT INTO jp_b VALUES (9000, 7, '1', 1, 0, 'a'), (-1, 7, 'z', NULL, 0, 'b')")
		for _, q := range queries[:6] {
			out = append(out, rowsToStr(t, db, sess, q))
		}
		mustExec(t, db, sess, "ROLLBACK")
		return out
	}
	screened := run()
	restore := catalog.SetJoinPushdown(false)
	unscreened := run()
	restoreBatching := catalog.SetJoinBatching(false)
	full := run()
	restoreBatching()
	restore()
	for i := range screened {
		if screened[i] != full[i] {
			t.Errorf("result %d differs:\nscreened %s\nfull     %s", i, screened[i], full[i])
		}
		if unscreened[i] != full[i] {
			t.Errorf("result %d differs:\nbatched  %s\nfull     %s", i, unscreened[i], full[i])
		}
	}
}
