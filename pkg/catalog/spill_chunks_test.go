package catalog

import (
	"fmt"
	"strings"
	"testing"
)

// spillPending writes the log and the index of a spill spillPutChunk
// writes at a time. With chunks of 7 writes, a transaction whose spills
// hold rewrites of the same keys across chunk boundaries (UPDATEs of
// every row, then some rows again, DELETEs, INSERTs, and writes rolled
// back to a savepoint, which reads each key's earlier write from the log)
// reads, inside the transaction and after COMMIT, what the same
// transaction reads without spilling.
func TestSpillChunksMatchUnspilled(t *testing.T) {
	run := func(spill bool) string {
		if spill {
			defer SetPendingSpillBytes(32 << 10)()
			prev := spillPutChunk
			spillPutChunk = 7
			defer func() { spillPutChunk = prev }()
		}
		c, _ := createCatalogWithTxnManager(t)
		bcExec(t, c, "CREATE TABLE sc (id INTEGER PRIMARY KEY, v INTEGER)")
		bcExec(t, c, "CREATE INDEX sc_v ON sc (v)")
		var sb strings.Builder
		sb.WriteString("INSERT INTO sc VALUES ")
		for i := 0; i < 3000; i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d)", i, i)
		}
		bcExec(t, c, sb.String())

		c.BeginTransaction(1)
		bcExec(t, c, "UPDATE sc SET v = v + 1")
		bcExec(t, c, "UPDATE sc SET v = v * 2 WHERE id % 3 = 0")
		if err := c.Savepoint("s1"); err != nil {
			t.Fatal(err)
		}
		bcExec(t, c, "UPDATE sc SET v = 0 WHERE id < 2000")
		bcExec(t, c, "DELETE FROM sc WHERE id > 2500")
		if err := c.RollbackToSavepoint("s1"); err != nil {
			t.Fatal(err)
		}
		bcExec(t, c, "DELETE FROM sc WHERE id % 7 = 0")
		bcExec(t, c, "INSERT INTO sc VALUES (5000, 4), (5001, 5), (5002, 3001)")
		if spill != (c.getCurrentTxn().spill != nil) {
			t.Fatalf("spilled: %v", c.getCurrentTxn().spill != nil)
		}
		var out strings.Builder
		dump := func() {
			for _, q := range []string{
				"SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM sc",
				"SELECT id FROM sc WHERE v = 4 ORDER BY id",
				"SELECT id, v FROM sc WHERE id IN (3, 6, 14, 2999, 5001)",
				"SELECT id FROM sc WHERE v BETWEEN 100 AND 110 ORDER BY id",
			} {
				fmt.Fprintf(&out, "%s: %v\n", q, bcExec(t, c, q).Rows)
			}
		}
		dump()
		if err := c.CommitTransaction(); err != nil {
			t.Fatal(err)
		}
		dump()
		if problems, err := c.CheckTable("sc"); err != nil || len(problems) != 0 {
			t.Fatalf("CHECK TABLE: %v %v", problems, err)
		}
		return out.String()
	}
	if want, got := run(false), run(true); got != want {
		t.Fatalf("spilled in chunks:\n%s\nunspilled:\n%s", got, want)
	}
}
