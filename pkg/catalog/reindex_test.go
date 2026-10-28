package catalog

import "testing"

func indexEntryCount(t *testing.T, c *Catalog, idx string) int {
	t.Helper()
	iter, err := c.indexTrees[idx].Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer iter.Close()
	n := 0
	for iter.HasNext() {
		if k, _, err := iter.Next(); err != nil {
			t.Fatal(err)
		} else if k == nil {
			break
		}
		n++
	}
	return n
}

// TestReindexRestoresLostEntries: Reindex rebuilds an index from the table
// rows (used to repair indexes damaged by the PK-update bug). It also used
// to scan only the base tree of a partitioned table, which holds no rows,
// so rebuilding a partitioned table's index emptied it.
func TestReindexRestoresLostEntries(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()

	for _, s := range []string{
		"CREATE TABLE r (id INTEGER PRIMARY KEY, a INTEGER)",
		"CREATE INDEX ra ON r (a)",
		"INSERT INTO r VALUES (1, 10), (2, 20), (3, 10)",
		"CREATE TABLE pt (id INTEGER PRIMARY KEY, a INTEGER) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))",
		"CREATE INDEX pa ON pt (a)",
		"INSERT INTO pt VALUES (1, 5), (50, 6)",
	} {
		if _, err := c.ExecuteQuery(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	// Damage the index: drop one entry.
	iter, err := c.indexTrees["ra"].Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	k, _, err := iter.Next()
	iter.Close()
	if err != nil || k == nil {
		t.Fatalf("index scan: %v", err)
	}
	if err := c.indexTrees["ra"].Delete(append([]byte(nil), k...)); err != nil {
		t.Fatal(err)
	}
	if n := indexEntryCount(t, c, "ra"); n != 2 {
		t.Fatalf("damaged index has %d entries, want 2", n)
	}

	if err := c.Reindex("ra"); err != nil {
		t.Fatalf("reindex by index name: %v", err)
	}
	if n := indexEntryCount(t, c, "ra"); n != 3 {
		t.Fatalf("index after REINDEX has %d entries, want 3", n)
	}
	if err := c.Reindex(""); err != nil {
		t.Fatalf("reindex all: %v", err)
	}
	if n := indexEntryCount(t, c, "pa"); n != 2 {
		t.Fatalf("partitioned table index after REINDEX has %d entries, want 2", n)
	}
	if err := c.Reindex("nosuch"); err == nil {
		t.Fatal("REINDEX of an unknown name succeeded")
	}
}
