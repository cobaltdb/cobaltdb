package catalog

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestIndexIfNotExistsPreservesOriginal(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "t (a INTEGER, b INTEGER)")
	run := func(sql string) {
		t.Helper()
		if _, err := c.ExecuteQuery(sql); err != nil {
			t.Fatal(err)
		}
	}
	run("INSERT INTO t VALUES (1,9),(2,9)")
	run("CREATE UNIQUE INDEX ux ON t(a)")
	original, version := c.indexTrees["ux"], c.schemaSeq.Load()
	c.BeginTransaction(42)
	if err := c.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	run("CREATE INDEX IF NOT EXISTS ux ON t(b)")
	run("CREATE UNIQUE INDEX IF NOT EXISTS ux ON t(b)")
	if err := c.RollbackToSavepoint("s"); err != nil {
		t.Fatal(err)
	}
	run("CREATE INDEX IF NOT EXISTS ux ON t(missing)")
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if c.indexTrees["ux"] != original || c.schemaSeq.Load() != version {
		t.Fatal("skipped CREATE changed the tree or schema version")
	}
	if _, err := c.ExecuteQuery("INSERT INTO t VALUES (1,8)"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("expected original uniqueness, got %v", err)
	}
}

func TestIndexPublicationAfterBuild(t *testing.T) {
	c := newTestCatalog(t)
	mustCreateTable(t, c, "t (a INTEGER)")
	if _, err := c.ExecuteQuery("INSERT INTO t VALUES (1),(1)"); err != nil {
		t.Fatal(err)
	}
	pages := func() int { return int(c.pool.AllocatedPageCount()) - c.pool.FreePageCount() }
	before := pages()
	for i := 0; i < 3; i++ {
		if _, err := c.ExecuteQuery("CREATE UNIQUE INDEX ix ON t(a)"); err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("expected duplicate on build, got %v", err)
		}
		if pages() != before || c.indexes["ix"] != nil || c.indexTrees["ix"] != nil {
			t.Fatalf("failed build retained state, pages %d -> %d", before, pages())
		}
	}
	if _, err := c.ExecuteQuery("CREATE INDEX ix ON t(a)"); err != nil {
		t.Fatal(err)
	}
	data, err := c.tree.Get([]byte("idx:ix"))
	if err != nil {
		t.Fatal(err)
	}
	var saved IndexDef
	if err := json.Unmarshal(data, &saved); err != nil || saved.Status != IndexActive || saved.RootPageID != c.indexes["ix"].RootPageID {
		t.Fatalf("persisted index %+v, error %v", saved, err)
	}
}

func TestUnfinishedIndexReplacement(t *testing.T) {
	for _, name := range []string{"pk", "ck"} {
		t.Run(name, func(t *testing.T) {
			c := newTestCatalog(t)
			mustCreateTable(t, c, "p (a INTEGER)")
			if _, err := c.ExecuteQuery("CREATE UNIQUE INDEX pk ON p(a)"); err != nil {
				t.Fatal(err)
			}
			mustCreateTable(t, c, "c (a INTEGER REFERENCES p(a))")
			if _, err := c.ExecuteQuery("CREATE INDEX ck ON c(a)"); err != nil {
				t.Fatal(err)
			}
			original := c.indexTrees[name]
			c.BeginTransaction(1)
			if err := c.DropIndexForReplacement(name, nil); err != nil {
				t.Fatal(err)
			}
			if err := c.CommitTransaction(); err == nil || !strings.Contains(err.Error(), "needed in a foreign key constraint") {
				t.Fatalf("expected missing replacement, got %v", err)
			}
			if err := c.RollbackTransaction(); err != nil || c.indexTrees[name] != original {
				t.Fatalf("rollback failed to restore original index: %v", err)
			}
		})
	}
}
