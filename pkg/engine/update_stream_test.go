package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A large buffered UPDATE writes its rows in chunks while it scans
// (catalog_update_stream.go). Every statement gives the counts, rows,
// index contents and errors of the collect-then-write pass: in autocommit
// and in a transaction whose earlier writes (inserts past the table's
// keys, updates, deletes) the scan must read as they were before its own
// chunks, through the index path, with LIMIT, with spilled writes, and
// when a row fails after chunks were written (nothing of the statement
// stays, the transaction's earlier writes do).
func TestChunkedUpdateMatchesCollectedUpdate(t *testing.T) {
	run := func(chunked bool) string {
		defer catalog.SetUpdateStreaming(chunked)()
		db, err := Open(filepath.Join(t.TempDir(), "u.db"), DefaultOptions())
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		ctx := WithSession(context.Background(), NewSession())
		var out strings.Builder
		exec := func(q string) {
			res, err := db.Exec(ctx, q)
			if err != nil {
				fmt.Fprintf(&out, "%s: error %v\n", q, err)
				return
			}
			fmt.Fprintf(&out, "%s: %d/%d\n", q, res.RowsAffected, res.ChangedRows())
		}
		dump := func(label string) {
			for _, q := range []string{
				"SELECT id, k, v, s FROM t ORDER BY id",
				"SELECT id FROM t WHERE k = 8",
				"SELECT COUNT(*), SUM(v) FROM t",
			} {
				rows, err := db.Query(ctx, q)
				if err != nil {
					fmt.Fprintf(&out, "%s %s: error %v\n", label, q, err)
					continue
				}
				fmt.Fprintf(&out, "%s %s: %v\n", label, q, rows.rows)
				rows.Close()
			}
		}
		exec("CREATE TABLE t (id INT PRIMARY KEY, k INT, v BIGINT, s VARCHAR(40), KEY kk (k))")
		for i := 0; i < 12000; i += 1000 {
			var sb strings.Builder
			sb.WriteString("INSERT INTO t VALUES ")
			for j := i; j < i+1000; j++ {
				if j > i {
					sb.WriteString(",")
				}
				fmt.Fprintf(&sb, "(%d, %d, %d, 'r%d')", j, j%100, j, j)
			}
			exec(sb.String())
		}
		exec("UPDATE t SET v = v + 1 WHERE id % 2 = 0")
		exec("UPDATE t SET k = k + 1, s = CONCAT(s, 'x') WHERE id < 9000")
		exec("UPDATE t SET v = v - 3 WHERE k IN (" + "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60)")
		exec("UPDATE t SET v = v + 7 LIMIT 5000")
		dump("autocommit")

		transaction := func(label string) {
			exec("BEGIN")
			var sb strings.Builder
			sb.WriteString("INSERT INTO t VALUES ")
			for j := 0; j < 100; j++ {
				if j > 0 {
					sb.WriteString(",")
				}
				fmt.Fprintf(&sb, "(%d, %d, %d, 'n%d')", 20000+j, j%100, j, j)
			}
			exec(sb.String())
			exec("UPDATE t SET v = -v WHERE id BETWEEN 100 AND 200")
			exec("DELETE FROM t WHERE id BETWEEN 300 AND 350")
			exec("UPDATE t SET v = v * 2, k = k + 5")
			dump(label + " in transaction")
			exec("COMMIT")
			dump(label + " committed")
		}
		transaction("plain")
		restore := catalog.SetPendingSpillBytes(64 << 10)
		transaction("spilled")
		restore()

		exec("BEGIN")
		exec("UPDATE t SET s = 'pre' WHERE id = 5")
		exec("UPDATE t SET v = IF(id = 10000, 9223372036854775807 + v, v + 1)")
		dump("failed")
		exec("COMMIT")
		dump("failed committed")
		rows, err := db.Query(ctx, "CHECK TABLE t")
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&out, "check: %v\n", rows.rows)
		rows.Close()
		return out.String()
	}
	want := run(false)
	before := catalog.UpdateChunkCount()
	got := run(true)
	if catalog.UpdateChunkCount() == before {
		t.Fatal("no UPDATE wrote chunks")
	}
	if got != want {
		gl, wl := strings.Split(got, "\n"), strings.Split(want, "\n")
		for i := range wl {
			if i >= len(gl) || gl[i] != wl[i] {
				g := ""
				if i < len(gl) {
					g = gl[i]
				}
				t.Fatalf("line %d differs:\nchunked:   %.300s\ncollected: %.300s", i, g, wl[i])
			}
		}
		t.Fatalf("chunked output has %d lines, collected %d", len(gl), len(wl))
	}
	if !strings.Contains(want, "error") || !strings.Contains(want, "OK") {
		t.Fatalf("the failing UPDATE or CHECK TABLE did not run as expected:\n%.2000s", want[len(want)-2000:])
	}
}
