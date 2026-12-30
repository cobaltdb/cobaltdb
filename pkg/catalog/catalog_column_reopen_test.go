package catalog_test

import (
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestRenameColumnRollbackReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rename.db")
	db, err := engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	legacyExec(t, db, "CREATE TABLE src (RowId INT PRIMARY KEY, Payload INT, KEY ix(Payload))")
	legacyExec(t, db, "RENAME TABLE src TO dst")
	c := db.GetCatalog()
	hist := "{}"
	if _, err = c.SetColumnHistogram("dst", "Payload", &hist); err != nil {
		t.Fatal(err)
	}
	if err = c.Save(); err != nil {
		t.Fatal(err)
	}
	c.BeginTransaction(42)
	for _, name := range []string{"rowid", "PAYLOAD"} {
		if err = c.AlterTableRenameColumn(&query.AlterTableStmt{Table: "dst", OldName: name, NewName: name + "_new"}); err != nil {
			t.Fatal(err)
		}
	}
	if err = c.RollbackTransaction(); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, legacyOpts())
	if err != nil {
		t.Fatal(err)
	}
	got, err := db.GetCatalog().GetTable("dst")
	if err != nil {
		t.Fatal(err)
	}
	if got.Columns[0].Name != "RowId" || len(got.PrimaryKey) != 1 || got.PrimaryKey[0] != "RowId" || got.Columns[1].Name != "Payload" || got.Histograms["Payload"] != hist {
		t.Fatalf("reopened columns %v, primary key %v, histograms %v", got.Columns, got.PrimaryKey, got.Histograms)
	}
	idx, err := db.GetCatalog().GetIndex("ix")
	if err != nil || len(idx.Columns) != 1 || idx.Columns[0] != "Payload" {
		t.Fatalf("reopened index %+v, %v", idx, err)
	}
}
