package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
)

// A single-table DISTINCT drops repeated rows while the table is read
// (catalog_distinct_scan.go) instead of after collecting every row: the
// rows kept, their order, case-insensitive values, LIMIT/OFFSET pages and
// a streamed result over the wire must be those of the pass after the
// scan.
func TestDistinctScanMatchesPostPass(t *testing.T) {
	db, err := engine.Open(filepath.Join(t.TempDir(), "d.db"), engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE ds (id INT PRIMARY KEY, g INT, h VARCHAR(10) COLLATE utf8mb4_general_ci, s VARCHAR(10), n INT, f DOUBLE, k INT, KEY dk (k))")
	hs := []string{"'a'", "'A'", "'b'", "'B '", "NULL", "'c'", "'ß'", "'s'"}
	ss := []string{"'5'", "'abc'", "'7x'", "NULL", "'1.5'"}
	for i := 1; i <= 12000; i += 2000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO ds VALUES ")
		for j := i; j < i+2000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			n := "NULL"
			if j%3 != 0 {
				n = fmt.Sprint(j % 17)
			}
			fmt.Fprintf(&sb, "(%d,%d,%s,%s,%s,%g,%d)", j, j%13, hs[j%len(hs)], ss[j%len(ss)], n, float64(j%7), j%50)
		}
		mustExec(t, db, sess, sb.String())
	}
	queries := []string{
		"SELECT DISTINCT h FROM ds",
		"SELECT DISTINCT g, h FROM ds",
		"SELECT DISTINCT s, n FROM ds WHERE n > 3",
		"SELECT DISTINCT h FROM ds LIMIT 3",
		"SELECT DISTINCT g, n FROM ds LIMIT 4 OFFSET 5",
		"SELECT DISTINCT g FROM ds LIMIT 100 OFFSET 10",
		"SELECT DISTINCT n + 0.0, f FROM ds",
		"SELECT DISTINCT n, f FROM ds",
		"SELECT DISTINCT LOWER(h), n % 3 FROM ds",
		"SELECT DISTINCT g FROM ds WHERE id IN (1, 14, 27, 2, 3, 40)",
		"SELECT DISTINCT g, h FROM ds WHERE k = 5",
		"SELECT DISTINCT g, h FROM ds WHERE k = 5 LIMIT 2",
		"SELECT DISTINCT * FROM ds WHERE id < 50",
		"SELECT COUNT(*) FROM (SELECT DISTINCT g, h FROM ds) x",
		"WITH c AS (SELECT DISTINCT s FROM ds) SELECT * FROM c",
		"SELECT DISTINCT h FROM ds ORDER BY h",
		"SELECT DISTINCT id % 5000, g FROM ds",
	}
	run := func() []string {
		var out []string
		for _, q := range queries {
			out = append(out, rowsToStr(t, db, sess, q))
		}
		mustExec(t, db, sess, "BEGIN")
		mustExec(t, db, sess, "UPDATE ds SET h = 'Q', g = 99 WHERE id % 50 = 0")
		mustExec(t, db, sess, "DELETE FROM ds WHERE id % 77 = 0")
		mustExec(t, db, sess, "INSERT INTO ds VALUES (20001, 1, 'q', 'x', 3, 1, 5), (0, 2, 'Z', NULL, NULL, NULL, 5)")
		for _, q := range queries[:4] {
			out = append(out, rowsToStr(t, db, sess, q))
		}
		out = append(out, rowsToStr(t, db, sess, queries[11]))
		mustExec(t, db, sess, "ROLLBACK")
		return out
	}
	scanned := run()
	// The values met go to a scratch file past the budget (keyDedupe).
	restoreSpill := catalog.SetUnionSpillBytes(1)
	spillsBefore := catalog.UnionSpillCount()
	spilled := run()
	if catalog.UnionSpillCount() == spillsBefore {
		t.Error("no DISTINCT values written to a scratch file")
	}
	restoreSpill()
	restore := catalog.SetDistinctScan(false)
	post := run()
	restore()
	for i := range post {
		if scanned[i] != post[i] {
			t.Errorf("result %d differs:\nin scan:   %.300s\npost pass: %.300s", i, scanned[i], post[i])
		}
		if spilled[i] != post[i] {
			t.Errorf("result %d differs:\nspilled:   %.300s\npost pass: %.300s", i, spilled[i], post[i])
		}
	}

	// Over the wire a DISTINCT of more than 4,096 rows streams (only its
	// keys held): the same rows as the pass after the scan.
	srv := protocol.NewMySQLServer(db, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	c, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	q := "SELECT DISTINCT id % 6000, h FROM ds"
	r, err := c.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	var wire []string
	for r.Next() {
		var a, b sql.NullString
		if err := r.Scan(&a, &b); err != nil {
			t.Fatal(err)
		}
		v := b.String
		if !b.Valid {
			v = "NULL"
		}
		wire = append(wire, a.String+"|"+v)
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	r.Close()
	defer catalog.SetDistinctScan(false)()
	want := rowsToStr(t, db, sess, q)
	if got := strings.Join(wire, ";"); got != want || len(wire) <= 4096 {
		t.Fatalf("streamed DISTINCT: %d rows, equal %v", len(wire), got == want)
	}
}
