package catalog

import (
	"errors"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/btree"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestIndexHistogramRollback(t *testing.T) {
	for _, kind := range []string{"unique", "primary", "composite"} {
		t.Run(kind, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			mustCreateTable(t, c, "src (payload INTEGER, other INTEGER)")
			hist := "{}"
			for _, column := range []string{"payload", "other"} {
				if _, err := c.SetColumnHistogram("src", column, &hist); err != nil {
					t.Fatal(err)
				}
			}
			if err := c.Save(); err != nil {
				t.Fatal(err)
			}
			check := func(want string) {
				t.Helper()
				reloaded := New(c.tree, pool, nil)
				if err := reloaded.Load(); err != nil {
					t.Fatal(err)
				}
				for _, cat := range []*Catalog{c, reloaded} {
					got, err := cat.GetTable("src")
					if err != nil {
						t.Fatal(err)
					}
					if got.Histograms["payload"] != want || got.Histograms["other"] != hist {
						t.Fatalf("expected payload %q and other %q, got %v", want, hist, got.Histograms)
					}
				}
			}
			c.BeginTransaction(42)
			if err := c.Savepoint("s"); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "unique":
				if err := c.CreateIndex(&query.CreateIndexStmt{Table: "src", Index: "ux", Columns: []string{"PAYLOAD"}, Unique: true}); err != nil {
					t.Fatal(err)
				}
			case "primary":
				if err := c.AlterTablePrimaryKey("src", []string{"PAYLOAD"}); err != nil {
					t.Fatal(err)
				}
			case "composite":
				if err := c.AlterTablePrimaryKey("src", []string{"payload", "other"}); err != nil {
					t.Fatal(err)
				}
				check(hist)
				if err := c.ReplacePrimaryKey("src", []string{"payload"}); err != nil {
					t.Fatal(err)
				}
			}
			check("")
			if err := c.RollbackToSavepoint("s"); err != nil {
				t.Fatal(err)
			}
			check(hist)
			if err := c.RollbackTransaction(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type histogramWriteFailure struct {
	btree.TreeStore
	key string
	err error
}

func (f histogramWriteFailure) Put(key, value []byte) error {
	if string(key) == f.key {
		return f.err
	}
	return f.TreeStore.Put(key, value)
}

func TestIndexHistogramWriteFailure(t *testing.T) {
	for _, key := range []string{"tbl:src", "idx:ux"} {
		t.Run(key, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			mustCreateTable(t, c, "src (payload INTEGER)")
			hist := "{}"
			if _, err := c.SetColumnHistogram("src", "payload", &hist); err != nil {
				t.Fatal(err)
			}
			if err := c.Save(); err != nil {
				t.Fatal(err)
			}
			tree := c.tree
			failure := errors.New("metadata write failed")
			c.tree = histogramWriteFailure{tree, key, failure}
			err := c.CreateIndex(&query.CreateIndexStmt{Table: "src", Index: "ux", Columns: []string{"payload"}, Unique: true})
			if !errors.Is(err, failure) {
				t.Fatalf("expected write error, got %v", err)
			}
			reloaded := New(tree, pool, nil)
			if err := reloaded.Load(); err != nil {
				t.Fatal(err)
			}
			for _, cat := range []*Catalog{c, reloaded} {
				got, err := cat.GetTable("src")
				if err != nil {
					t.Fatal(err)
				}
				if got.Histograms["payload"] != hist || len(cat.GetTableIndexes("src")) != 0 {
					t.Fatalf("partial index creation after %s failure", key)
				}
			}
		})
	}
}

func TestTemporaryIndexUndo(t *testing.T) {
	c, pool := newMetadataIsolationCatalog(t)
	defer pool.Close()
	if err := c.CreateTable(&query.CreateTableStmt{Table: "src", Temporary: true, Columns: []*query.ColumnDef{{Name: "payload", Type: query.TokenInteger}}}); err != nil {
		t.Fatal(err)
	}
	c.BeginTransaction(42)
	if err := c.CreateIndex(&query.CreateIndexStmt{Table: "src", Index: "ix", Columns: []string{"payload"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Savepoint("s"); err != nil {
		t.Fatal(err)
	}
	if err := c.RenameIndex("src", "ix", "next"); err != nil {
		t.Fatal(err)
	}
	if err := c.RollbackToSavepoint("s"); err != nil {
		t.Fatal(err)
	}
	if got := c.GetTableIndexes("src"); len(got) != 1 || got[0].Name != "ix" {
		t.Fatalf("after savepoint rollback %v", got)
	}
	if err := c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if got := c.GetTableIndexes("src"); len(got) != 0 {
		t.Fatalf("after rollback %v", got)
	}
}
