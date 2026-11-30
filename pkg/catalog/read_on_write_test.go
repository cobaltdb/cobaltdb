package catalog

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/txn"
)

// A buffered UPDATE or DELETE gives each row's read to the row's pending
// write (PendingWrite.read, readOnWrite) instead of recording it in
// readValues, which held ~140 bytes a row until COMMIT; the read spills
// with the write. COMMIT still fails when another transaction that takes
// no row lock (catalog calls are not marked for row locks) changed a row
// the statement read, whether its writes stayed in memory or spilled,
// and commits otherwise; a key the transaction read before keeps that
// first read.
func TestUpdateDeleteReadsRideOnWrites(t *testing.T) {
	const rows = 6000
	for _, spill := range []bool{false, true} {
		for _, stmt := range []string{"UPDATE rw SET v = v + 1", "DELETE FROM rw WHERE v >= 0"} {
			for _, interfere := range []bool{false, true} {
				name := fmt.Sprintf("spill=%v/%s/interfere=%v", spill, strings.Fields(stmt)[0], interfere)
				t.Run(name, func(t *testing.T) {
					if spill {
						defer SetPendingSpillBytes(64 << 10)()
					}
					c, _ := createCatalogWithTxnManager(t)
					bcExec(t, c, "CREATE TABLE rw (id INTEGER PRIMARY KEY, v INTEGER)")
					for i := 0; i < rows; i += 500 {
						var sb strings.Builder
						sb.WriteString("INSERT INTO rw VALUES ")
						for j := i; j < i+500; j++ {
							if j > i {
								sb.WriteString(",")
							}
							fmt.Fprintf(&sb, "(%d, %d)", j, j)
						}
						bcExec(t, c, sb.String())
					}

					c.BeginTransaction(1)
					bcExec(t, c, "SELECT v FROM rw WHERE id = 7 FOR UPDATE") // a read before the statement
					bcExec(t, c, stmt)
					ts := c.getCurrentTxn()
					if spill != (ts.spill != nil) {
						t.Fatalf("spilled: %v", ts.spill != nil)
					}
					carried := 0
					for _, pw := range ts.pendingFrom(0) {
						if pw.hasRead {
							carried++
						}
					}
					if carried != rows-1 || len(ts.readValues) > 1 {
						t.Fatalf("%d writes carry their read, %d reads recorded", carried, len(ts.readValues))
					}
					if interfere {
						done := make(chan error)
						go func() {
							c.BeginTransaction(2)
							_, err := c.ExecuteQuery("UPDATE rw SET v = -5 WHERE id = 4500")
							if err == nil {
								err = c.CommitTransaction()
							}
							done <- err
						}()
						if err := <-done; err != nil {
							t.Fatal(err)
						}
					}
					err := c.CommitTransaction()
					if interfere {
						if !errors.Is(err, txn.ErrConflict) {
							t.Fatalf("COMMIT after a concurrent change: %v, want a conflict", err)
						}
						_ = c.RollbackTransaction()
						r := bcExec(t, c, "SELECT COUNT(*), SUM(v) FROM rw")
						if got := fmt.Sprint(r.Rows); got != fmt.Sprintf("[[%d %d]]", rows, rows*(rows-1)/2-4505) {
							t.Fatalf("after the failed COMMIT: %s", got)
						}
						return
					}
					if err != nil {
						t.Fatal(err)
					}
					want := fmt.Sprintf("[[%d %d]]", rows, rows*(rows-1)/2+rows)
					if strings.HasPrefix(stmt, "DELETE") {
						want = "[[0 <nil>]]"
					}
					if got := fmt.Sprint(bcExec(t, c, "SELECT COUNT(*), SUM(v) FROM rw").Rows); got != want {
						t.Fatalf("after COMMIT: %s, want %s", got, want)
					}
				})
			}
		}
	}
}
