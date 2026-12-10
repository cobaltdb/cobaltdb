package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ORDER BY ... LIMIT keeps the page's rows in a heap while scanning
// (catalog_order_topn.go) instead of sorting every row; rows, tie order
// and warnings must be those of the full sort.
func TestOrderLimitTopNMatchesFullSort(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE tn (id INT PRIMARY KEY, v INT, s VARCHAR(10) COLLATE utf8mb4_general_ci, e ENUM('x','b','a'), d DECIMAL(6,2), j JSON, f DOUBLE, k INT, KEY (k))")
	var sb strings.Builder
	sb.WriteString("INSERT INTO tn VALUES ")
	ss := []string{"'a'", "'A'", "'b'", "NULL", "'ab'", "'B'", "'ä'"}
	es := []string{"'x'", "'b'", "'a'", "NULL"}
	js := []string{"'1'", "'\"a\"'", "'[1,2]'", "'{\"a\":1}'", "NULL", "'2.5'"}
	for i := 1; i <= 6000; i++ {
		if i > 1 {
			sb.WriteString(",")
		}
		v := "NULL"
		if i%9 != 0 {
			v = fmt.Sprint(i % 37)
		}
		fmt.Fprintf(&sb, "(%d,%s,%s,%s,%d.%02d,%s,%d.5,%d)", i, v, ss[i%len(ss)], es[i%len(es)], i%50, i%100, js[i%len(js)], i%13, i%200)
	}
	mustExec(t, db, sess, sb.String())
	// Values whose best rows come late and in no order (a fixed
	// pseudo-random sequence): the heap replaces and pushes out values.
	mustExec(t, db, sess, "CREATE TABLE tr (id INT PRIMARY KEY, g INT, o INT)")
	sb.Reset()
	sb.WriteString("INSERT INTO tr VALUES ")
	x := uint32(7)
	for i := 1; i <= 4000; i++ {
		if i > 1 {
			sb.WriteString(",")
		}
		x = x*1103515245 + 12345
		g := (x >> 8) % 300
		x = x*1103515245 + 12345
		fmt.Fprintf(&sb, "(%d,%d,%d)", i, g, int((x>>8)%5000)-i/2)
	}
	mustExec(t, db, sess, sb.String())
	queries := []string{
		"SELECT DISTINCT g FROM tr ORDER BY o LIMIT 40",
		"SELECT DISTINCT g FROM tr ORDER BY o DESC LIMIT 25 OFFSET 10",
		"SELECT DISTINCT g, o % 3 AS m FROM tr ORDER BY o LIMIT 60",
		"SELECT DISTINCT g % 50 AS h FROM tr ORDER BY id DESC LIMIT 20",
		"SELECT id, v FROM tn ORDER BY v LIMIT 10",
		"SELECT id, v FROM tn ORDER BY v DESC LIMIT 25",
		"SELECT id, v, s FROM tn ORDER BY v, s LIMIT 40 OFFSET 100",
		"SELECT * FROM tn ORDER BY s DESC, id LIMIT 7",
		"SELECT id, s FROM tn ORDER BY s LIMIT 15",
		"SELECT id, e FROM tn ORDER BY e DESC LIMIT 12",
		"SELECT id, d FROM tn WHERE v > 20 ORDER BY d DESC LIMIT 9 OFFSET 3",
		"SELECT id, j FROM tn ORDER BY j LIMIT 11",
		"SELECT id FROM tn ORDER BY f + v, id DESC LIMIT 20",
		"SELECT id, v % 5 AS m FROM tn ORDER BY m, v DESC LIMIT 30",
		"SELECT id, v FROM tn ORDER BY v LIMIT 5000",
		"SELECT id, v FROM tn ORDER BY v LIMIT 9000",
		"SELECT id, v FROM tn WHERE k = 17 ORDER BY v DESC LIMIT 4",
		"SELECT id, v FROM tn WHERE k IN (3, 9, 11) ORDER BY v, s LIMIT 6",
		"SELECT id, v / (v - 7) AS q FROM tn ORDER BY q LIMIT 8",
		"SELECT id FROM tn ORDER BY v IS NULL, v LIMIT 3",
		"SELECT id, s FROM tn ORDER BY s COLLATE utf8mb4_bin LIMIT 10",
		"SELECT id, v FROM tn ORDER BY v LIMIT 0",
		"SELECT id, v FROM tn ORDER BY v LIMIT 3 OFFSET 5990",
		"SELECT id, k FROM tn ORDER BY k DESC LIMIT 20 OFFSET 100",
		"SELECT id, k FROM tn ORDER BY k DESC LIMIT 45",
		"SELECT id, k FROM tn WHERE v > 3 ORDER BY k DESC LIMIT 33 OFFSET 7",
		"SELECT id, k, v FROM tn ORDER BY k DESC, v DESC LIMIT 25",
		// DISTINCT keeps one row per value in the heap: the first of the
		// value's rows in sorted order (case-insensitive values sorted
		// byte-wise, hidden ORDER BY columns, backward index ties).
		"SELECT DISTINCT v FROM tn ORDER BY v LIMIT 10",
		"SELECT DISTINCT v FROM tn ORDER BY v DESC LIMIT 5 OFFSET 3",
		"SELECT DISTINCT s FROM tn ORDER BY s LIMIT 4",
		"SELECT DISTINCT s FROM tn ORDER BY s COLLATE utf8mb4_bin DESC LIMIT 3",
		"SELECT DISTINCT s, e FROM tn ORDER BY e, s LIMIT 9",
		"SELECT DISTINCT s FROM tn ORDER BY id DESC LIMIT 4",
		"SELECT DISTINCT s FROM tn ORDER BY v, id LIMIT 6",
		"SELECT DISTINCT v % 4 AS m, s FROM tn WHERE id > 100 ORDER BY m DESC, s LIMIT 7",
		"SELECT DISTINCT j FROM tn ORDER BY j LIMIT 4",
		"SELECT DISTINCT k FROM tn ORDER BY k DESC LIMIT 6",
		"SELECT DISTINCT k, s FROM tn WHERE k IN (3, 9) ORDER BY k DESC LIMIT 5",
		"SELECT DISTINCT d FROM tn ORDER BY d LIMIT 30 OFFSET 20",
		"SELECT DISTINCT v FROM tn ORDER BY v LIMIT 100",
		"SELECT DISTINCT s FROM tn ORDER BY f DESC LIMIT 5",
	}
	run := func() []string {
		var out []string
		for _, q := range queries {
			out = append(out, rowsToStr(t, db, sess, q), rowsToStr(t, db, sess, "SHOW WARNINGS"))
		}
		mustExec(t, db, sess, "BEGIN")
		mustExec(t, db, sess, "UPDATE tn SET v = -1 WHERE id % 500 = 0")
		mustExec(t, db, sess, "DELETE FROM tn WHERE id % 7 = 3")
		mustExec(t, db, sess, "INSERT INTO tn (id, v, s, k) VALUES (90000, -1, 'zz', 17), (0, NULL, 'a', 17)")
		for _, q := range queries[:7] {
			out = append(out, rowsToStr(t, db, sess, q))
		}
		mustExec(t, db, sess, "ROLLBACK")
		return out
	}
	top := run()
	restore := catalog.SetTopN(false)
	full := run()
	restore()
	for i := range top {
		if top[i] != full[i] {
			t.Errorf("result %d differs:\ntop-N %s\nfull  %s", i, top[i], full[i])
		}
	}
}
