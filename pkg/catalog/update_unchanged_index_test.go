package catalog

import (
	"fmt"
	"testing"
)

// An UPDATE leaves an index alone when the row's key in it does not
// change (bufferUpdateEntry, applyUpdateEntryDirect): it used to delete
// and insert the same entry for every index of every row. On both paths,
// rows changed earlier in the transaction, inserted in it, rekeyed by a
// primary key change, and whose indexed values change, keep their index
// entries right inside the transaction, after COMMIT and after a ROLLBACK
// (CHECK TABLE compares every index with the rows).
func TestUpdateLeavesUnchangedIndexEntries(t *testing.T) {
	t.Run("buffered", func(t *testing.T) {
		c, _ := createCatalogWithTxnManager(t)
		updateLeavesUnchangedIndexEntries(t, c, true)
	})
	t.Run("direct", func(t *testing.T) {
		c, _ := createCatalogWithTxnManager(t)
		c.enableBufferedWrites = false
		updateLeavesUnchangedIndexEntries(t, c, false)
	})
}

func updateLeavesUnchangedIndexEntries(t *testing.T, c *Catalog, buffered bool) {
	bcExec(t, c, "CREATE TABLE ui (id INTEGER PRIMARY KEY, k INTEGER, code TEXT, c TEXT)")
	bcExec(t, c, "CREATE INDEX ui_k ON ui (k)")
	bcExec(t, c, "CREATE UNIQUE INDEX ui_code ON ui (code)")
	for i := 1; i <= 20; i++ {
		bcExec(t, c, fmt.Sprintf("INSERT INTO ui VALUES (%d, %d, 'c%d', 'r')", i, i%5, i))
	}

	c.BeginTransaction(1)
	bcExec(t, c, "INSERT INTO ui VALUES (21, 3, 'c21', 'new')")
	bcExec(t, c, "UPDATE ui SET k = 9 WHERE id = 2")
	bcExec(t, c, "UPDATE ui SET id = 40 WHERE id = 4")
	ts := c.getCurrentTxn()
	if buffered != c.isBufferedMode() {
		t.Fatalf("buffered mode %v", c.isBufferedMode())
	}
	start := ts.pendingLen()
	bcExec(t, c, "UPDATE ui SET c = 'x'")
	updates := 0
	for _, pw := range ts.pendingFrom(start) {
		updates += len(pw.IndexUpdates)
	}
	if updates != 0 {
		t.Errorf("an UPDATE of an unindexed column buffered %d index updates", updates)
	}
	bcExec(t, c, "UPDATE ui SET k = k + 1, c = 'y' WHERE id IN (5, 21)")

	check := func(when string) {
		t.Helper()
		for q, want := range map[string]string{
			"SELECT id FROM ui WHERE k = 9 ORDER BY id":             "[[2]]",
			"SELECT id FROM ui WHERE k = 4 ORDER BY id":             "[[9] [14] [19] [21] [40]]",
			"SELECT id FROM ui WHERE k = 1 ORDER BY id":             "[[1] [5] [6] [11] [16]]",
			"SELECT id, c FROM ui WHERE code = 'c4'":                "[[40 x]]",
			"SELECT id, c FROM ui WHERE code = 'c21'":               "[[21 y]]",
			"SELECT COUNT(*) FROM ui WHERE c = 'x' OR c = 'y'":      "[[21]]",
			"SELECT id FROM ui WHERE k = 0 AND id > 10 ORDER BY id": "[[15] [20]]",
		} {
			r, err := c.ExecuteQuery(q)
			if err != nil {
				t.Fatalf("%s: %s: %v", when, q, err)
			}
			if got := fmt.Sprint(r.Rows); got != want {
				t.Errorf("%s: %s = %s, want %s", when, q, got, want)
			}
		}
	}
	check("in transaction")
	if err := c.CommitTransaction(); err != nil {
		t.Fatal(err)
	}
	check("committed")
	c.BeginTransaction(2)
	bcExec(t, c, "UPDATE ui SET c = 'z'")
	bcExec(t, c, "UPDATE ui SET id = 50, k = 7 WHERE id = 40")
	bcExec(t, c, "UPDATE ui SET c = 'w' WHERE k = 7")
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	check("rolled back")
	problems, err := c.CheckTable("ui")
	if err != nil || len(problems) != 0 {
		t.Fatalf("CHECK TABLE: %v %v", problems, err)
	}
}
