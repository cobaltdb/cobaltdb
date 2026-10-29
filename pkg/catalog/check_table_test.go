package catalog

import (
	"strings"
	"testing"
)

// CheckTable reports an index that lost an entry or holds one no row calls
// for, on plain and partitioned tables, and Reindex clears the report.
func TestCheckTableFindsIndexDamage(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()
	for _, s := range []string{
		"CREATE TABLE r (id INTEGER PRIMARY KEY, a INTEGER)",
		"CREATE INDEX ra ON r (a)",
		"INSERT INTO r VALUES (1, 10), (2, 20), (3, 10)",
		"CREATE TABLE pt (id INTEGER PRIMARY KEY, a INTEGER) PARTITION BY RANGE(id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (100))",
		"CREATE UNIQUE INDEX pa ON pt (a)",
		"INSERT INTO pt VALUES (1, 5), (50, 6)",
	} {
		if _, err := c.ExecuteQuery(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, table := range []string{"r", "pt"} {
		if problems, err := c.CheckTable(table); err != nil || len(problems) != 0 {
			t.Fatalf("intact %s: %v, %v", table, problems, err)
		}
	}
	if _, err := c.CheckTable("nosuch"); err == nil {
		t.Fatal("CheckTable of a missing table succeeded")
	}

	// Lose one entry of ra and add a stray one to pa.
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
	if err := c.indexTrees["pa"].Put([]byte("I:99"), []byte("nowhere")); err != nil {
		t.Fatal(err)
	}
	for table, want := range map[string]string{
		"r":  "index ra: 1 entries missing, 0 entries without a matching row",
		"pt": "index pa: 0 entries missing, 1 entries without a matching row",
	} {
		problems, err := c.CheckTable(table)
		if err != nil || len(problems) != 1 || !strings.Contains(problems[0], want) {
			t.Errorf("damaged %s: %v, %v; want %q", table, problems, err, want)
		}
		if err := c.Reindex(table); err != nil {
			t.Fatal(err)
		}
		if problems, err := c.CheckTable(table); err != nil || len(problems) != 0 {
			t.Errorf("%s after REINDEX: %v, %v", table, problems, err)
		}
	}
}

// TableChecksum depends on the rows only: equal tables give equal sums.
func TestTableChecksum(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()
	for _, s := range []string{
		"CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT)",
		"CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT)",
		"INSERT INTO a VALUES (1, 'x'), (2, 'y')",
		"INSERT INTO b VALUES (2, 'y'), (1, 'x')",
	} {
		if _, err := c.ExecuteQuery(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	sa, err := c.TableChecksum("a")
	if err != nil {
		t.Fatal(err)
	}
	if sb, err := c.TableChecksum("b"); err != nil || sb != sa {
		t.Errorf("equal tables: %d vs %d, %v", sa, sb, err)
	}
	if _, err := c.ExecuteQuery("DELETE FROM b WHERE id = 2"); err != nil {
		t.Fatal(err)
	}
	if sb, err := c.TableChecksum("b"); err != nil || sb == sa {
		t.Errorf("after DELETE: %d vs %d, %v", sa, sb, err)
	}
}
