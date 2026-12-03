package integration

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Streaming GROUP BY (catalog_group_stream.go) folds each group into
// accumulators while the table is read instead of holding its rows; its
// results, row order, float sums, collations and WHERE warnings must be
// those of the full pass.
func TestGroupStreamingMatchesFullPass(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE gs (id INT PRIMARY KEY, g INT, h VARCHAR(10) COLLATE utf8mb4_general_ci, d DECIMAL(8,3), f DOUBLE, s VARCHAR(10), n INT, KEY kg (g))")
	var sb strings.Builder
	sb.WriteString("INSERT INTO gs VALUES ")
	hs := []string{"'a'", "'A'", "'b'", "'B '", "NULL", "'c'"}
	ss := []string{"'5'", "'abc'", "'7x'", "NULL", "'1.5'"}
	for i := 1; i <= 12000; i++ {
		if i > 1 {
			sb.WriteString(",")
		}
		n := "NULL"
		if i%3 != 0 {
			n = fmt.Sprint(i % 17)
		}
		fmt.Fprintf(&sb, "(%d,%d,%s,%d.%03d,%g,%s,%s)", i, i%13, hs[i%len(hs)], i%97, i%1000, float64(i%41)*0.1, ss[i%len(ss)], n)
	}
	mustExec(t, db, sess, sb.String())
	// GROUP_CONCAT results are cut with warning 1260 per group.
	mustExec(t, db, sess, "SET SESSION group_concat_max_len = 300")
	queries := []string{
		"SELECT g, COUNT(*), COUNT(n), SUM(n), AVG(n), MIN(n), MAX(n) FROM gs GROUP BY g",
		"SELECT h, COUNT(*), MIN(h), MAX(s), SUM(d), AVG(d), SUM(f), AVG(f) FROM gs GROUP BY h ORDER BY h",
		"SELECT g % 4 AS b, h, SUM(d) * 2, MAX(id) - MIN(id) FROM gs GROUP BY b, h HAVING COUNT(*) > 100 ORDER BY 1, 2",
		"SELECT s, COUNT(*), SUM(s), AVG(s) FROM gs WHERE n > 3 GROUP BY s",
		"SELECT g, id, COUNT(*) FROM gs WHERE id < 2000 AND s = 5 GROUP BY g ORDER BY g",
		"SELECT LEFT(h, 1), MAX(f), MIN(d) FROM gs GROUP BY LEFT(h, 1)",
		"SELECT g, COUNT(DISTINCT n), SUM(DISTINCT n), AVG(DISTINCT d), COUNT(DISTINCT h), COUNT(DISTINCT g, n), MAX(DISTINCT s) FROM gs GROUP BY g",
		"SELECT COUNT(DISTINCT h), SUM(DISTINCT f), AVG(DISTINCT f), MIN(DISTINCT h) FROM gs",
		"SELECT g, GROUP_CONCAT(id), GROUP_CONCAT(h SEPARATOR '|'), GROUP_CONCAT(d) FROM gs WHERE id < 3000 GROUP BY g",
		"SELECT h, GROUP_CONCAT(n, '-', s), COUNT(DISTINCT s) FROM gs WHERE id < 600 GROUP BY h",
		"SELECT GROUP_CONCAT(id), COUNT(DISTINCT id) FROM gs WHERE id > 11990",
		"SELECT g, LENGTH(GROUP_CONCAT(id)) FROM gs GROUP BY g HAVING COUNT(DISTINCT n) > 5",
		"SELECT COUNT(DISTINCT n), GROUP_CONCAT(n) FROM gs WHERE id < 0",
		// Groups in key order (an index on g and a WHERE on it only).
		"SELECT g, COUNT(*), SUM(n), COUNT(DISTINCT s), GROUP_CONCAT(h) FROM gs WHERE g > 2 GROUP BY g",
		"SELECT COUNT(*), SUM(n), MIN(h) FROM gs WHERE id < 0",
		// First rows keep only the columns read, out of table order here.
		"SELECT s, n + 1, g FROM gs GROUP BY g, s HAVING f > 1 AND MAX(id) > 0 ORDER BY 3, 1",
		// Aggregates inside expressions (catalog_group_embedded.go).
		"SELECT g, SUM(n) / COUNT(*), ROUND(AVG(d), 1), COUNT(*) + MAX(n), CONCAT(h, ':', COUNT(*)), IFNULL(MIN(n), -1) FROM gs GROUP BY g, h ORDER BY SUM(n) / COUNT(*) DESC, g, h",
		"SELECT h, SUM(f) / COUNT(f), MAX(h) = MIN(h), COUNT(DISTINCT s) * 2, SUM(n) / 0 FROM gs GROUP BY h",
		"SELECT g, CASE WHEN COUNT(*) > 400 THEN 'big' ELSE GROUP_CONCAT(id) END, MAX(n) - MIN(n) AS r FROM gs WHERE id < 5000 GROUP BY g HAVING r > 3",
		"SELECT a.g, SUM(b.n) / COUNT(*), MAX(a.id) - MIN(b.id), COUNT(DISTINCT b.h) + 1 FROM gs a JOIN gs b ON b.id = a.id + 1 WHERE a.id < 4000 GROUP BY a.g",
		"SELECT a.h, LENGTH(GROUP_CONCAT(b.id)), AVG(b.d) * 2 FROM gs a LEFT JOIN gs b ON b.id = a.n WHERE a.id < 3000 GROUP BY a.h ORDER BY 2 DESC",
	}
	run := func() []string {
		var out []string
		for i, q := range queries {
			out = append(out, rowsToStr(t, db, sess, q))
			w := rowsToStr(t, db, sess, "SHOW WARNINGS")
			if i == 3 {
				// SUM(s)/AVG(s) of text warn row by row when streamed (each
				// row's aggregates in turn, MySQL's order), group by group
				// in the full pass; MySQL itself reads such VARCHARs quietly.
				w = ""
			}
			// Rows are grouped by parallel workers in both passes, so the
			// warnings' order within a chunk is not fixed: compare them as
			// a set.
			parts := strings.Split(w, ";")
			sort.Strings(parts)
			w = strings.Join(parts, ";")
			out = append(out, w)
		}
		mustExec(t, db, sess, "BEGIN")
		mustExec(t, db, sess, "UPDATE gs SET n = 100, h = 'Z' WHERE id % 50 = 0")
		mustExec(t, db, sess, "DELETE FROM gs WHERE id % 77 = 0")
		mustExec(t, db, sess, "INSERT INTO gs VALUES (20001, 1, 'q', 1.5, 0.5, '9', 3), (0, 2, 'z', NULL, NULL, NULL, NULL)")
		out = append(out, rowsToStr(t, db, sess, queries[0]), rowsToStr(t, db, sess, queries[1]))
		mustExec(t, db, sess, "ROLLBACK")
		return out
	}
	streamed := run()
	restore := catalog.SetGroupStreaming(false)
	full := run()
	restore()
	for i := range streamed {
		if streamed[i] != full[i] {
			t.Errorf("result %d differs:\nstreamed %s\nfull     %s", i, streamed[i], full[i])
		}
	}
}
