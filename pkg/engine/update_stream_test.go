package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// dmlScript runs statements through exec and records the table's state
// through dump; a chunked and a collected run must record the same.
type dmlScript func(exec func(string), dump func(string))

// chunkedDMLDifferential runs script against a fresh table t (rows rows)
// with chunked writes off and on (setStreaming) and compares what both
// runs record; chunks must count the chunked run's chunks.
func chunkedDMLDifferential(t *testing.T, rows int, setStreaming func(bool) func(), chunks func() int64, script dmlScript) {
	t.Helper()
	run := func(chunked bool) string {
		defer setStreaming(chunked)()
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
		for i := 0; i < rows; i += 1000 {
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
		script(exec, dump)
		res, err := db.Query(ctx, "CHECK TABLE t")
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&out, "check: %v\n", res.rows)
		res.Close()
		return out.String()
	}
	want := run(false)
	before := chunks()
	got := run(true)
	if chunks() == before {
		t.Fatal("no statement wrote chunks")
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
		t.Fatalf("the failing statement or CHECK TABLE did not run as expected:\n%.2000s", want[len(want)-2000:])
	}
}

// pendingWritesThen opens a transaction whose earlier writes (inserts
// past the table's keys, updates, deletes) a later statement's scan must
// read as they were before its own chunks, runs stmt, records the state
// inside the transaction and after COMMIT.
func pendingWritesThen(exec func(string), dump func(string), label, stmt string) {
	exec("BEGIN")
	var sb strings.Builder
	sb.WriteString("INSERT INTO t VALUES ")
	for j := 0; j < 100; j++ {
		if j > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d, %d, %d, 'n%d')", 900000+j, j%100, j, j)
	}
	exec(sb.String())
	exec("UPDATE t SET v = -v WHERE id BETWEEN 100 AND 200")
	exec("DELETE FROM t WHERE id BETWEEN 300 AND 350")
	exec(stmt)
	dump(label + " in transaction")
	exec("COMMIT")
	dump(label + " committed")
}

const sixtyKeys = "1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60"

// A large buffered UPDATE writes its rows in chunks while it scans
// (catalog_update_stream.go). Every statement gives the counts, rows,
// index contents and errors of the collect-then-write pass: in autocommit
// and after a transaction's own writes, through the index path, with
// LIMIT, with spilled writes, and when a row fails after chunks were
// written (nothing of the statement stays, the transaction's earlier
// writes do).
func TestChunkedUpdateMatchesCollectedUpdate(t *testing.T) {
	chunkedDMLDifferential(t, 12000, catalog.SetUpdateStreaming, catalog.UpdateChunkCount, func(exec func(string), dump func(string)) {
		exec("UPDATE t SET v = v + 1 WHERE id % 2 = 0")
		exec("UPDATE t SET k = k + 1, s = CONCAT(s, 'x') WHERE id < 9000")
		exec("UPDATE t SET v = v - 3 WHERE k IN (" + sixtyKeys + ")")
		exec("UPDATE t SET v = v + 7 LIMIT 5000")
		dump("autocommit")
		pendingWritesThen(exec, dump, "plain", "UPDATE t SET v = v * 2, k = k + 5")
		restore := catalog.SetPendingSpillBytes(64 << 10)
		pendingWritesThen(exec, dump, "spilled", "UPDATE t SET v = v * 2, k = k + 5")
		restore()
		exec("BEGIN")
		exec("UPDATE t SET s = 'pre' WHERE id = 5")
		exec("UPDATE t SET v = IF(id = 10000, 9223372036854775807 + v, v + 1)")
		dump("failed")
		exec("COMMIT")
		dump("failed committed")
	})
}

// Chunked DELETEs (catalog_delete_stream.go) likewise match the
// collect-then-write pass.
func TestChunkedDeleteMatchesCollectedDelete(t *testing.T) {
	chunkedDMLDifferential(t, 40000, catalog.SetDeleteStreaming, catalog.DeleteChunkCount, func(exec func(string), dump func(string)) {
		exec("DELETE FROM t WHERE id % 5 = 0")
		exec("DELETE FROM t WHERE k IN (" + sixtyKeys + ") AND id > 30000")
		exec("DELETE FROM t WHERE s LIKE 'r1%' LIMIT 5000")
		dump("autocommit")
		pendingWritesThen(exec, dump, "plain", "DELETE FROM t WHERE v % 3 = 0")
		restore := catalog.SetPendingSpillBytes(64 << 10)
		pendingWritesThen(exec, dump, "spilled", "DELETE FROM t WHERE v % 4 = 1 OR v < 0")
		restore()
		exec("BEGIN")
		exec("UPDATE t SET s = 'pre' WHERE id = 7")
		exec("DELETE FROM t WHERE IF(id > 39000, 9223372036854775807 + v, 1) > 0")
		dump("failed")
		exec("COMMIT")
		dump("failed committed")
	})
}
