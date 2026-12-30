package catalog

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestColumnHistogramDDL(t *testing.T) {
	for _, op := range []string{"drop", "modify", "rejected", "rename"} {
		t.Run(op, func(t *testing.T) {
			c, pool := newMetadataIsolationCatalog(t)
			defer pool.Close()
			mustCreateTable(t, c, "src (id INTEGER PRIMARY KEY, payload INTEGER, other INTEGER)")
			hist := "{}"
			if _, err := c.SetColumnHistogram("src", "payload", &hist); err != nil {
				t.Fatal(err)
			}
			if err := c.Save(); err != nil {
				t.Fatal(err)
			}
			check := func(cat *Catalog, want string) {
				t.Helper()
				got, err := cat.GetTable("src")
				if err != nil {
					t.Fatal(err)
				}
				if got.Histograms["payload"] != want {
					t.Fatalf("expected payload histogram %q, got %v", want, got.Histograms)
				}
			}
			stmt := &query.AlterTableStmt{Table: "src", Action: "MODIFY", Column: query.ColumnDef{Name: "PAYLOAD", Type: query.TokenText}}
			switch op {
			case "rejected":
				stmt.Column.PrimaryKey = true
				if err := c.AlterTableModifyColumn(stmt); err == nil {
					t.Fatal("unexpected success adding a primary key")
				}
				check(c, hist)
			case "rename":
				if err := c.AlterTableRenameColumn(&query.AlterTableStmt{Table: "src", OldName: "PAYLOAD", NewName: "renamed"}); err != nil {
					t.Fatal(err)
				}
				check(c, "")
				// Load directly from the catalog tree. Save would mask stale metadata.
				reloaded := New(c.tree, pool, nil)
				if err := reloaded.Load(); err != nil {
					t.Fatal(err)
				}
				check(reloaded, "")
			default:
				c.BeginTransaction(42)
				defer c.RollbackTransaction()
				if err := c.Savepoint("s"); err != nil {
					t.Fatal(err)
				}
				alter := c.AlterTableModifyColumn
				if op == "drop" {
					alter = c.AlterTableDropColumn
				}
				if err := alter(stmt); err != nil {
					t.Fatal(err)
				}
				check(c, "")
				if _, err := c.SetColumnHistogram("src", "other", &hist); err != nil {
					t.Fatal(err)
				}
				if err := c.RollbackToSavepoint("s"); err != nil {
					t.Fatal(err)
				}
				check(c, hist)
				got, err := c.GetTable("src")
				if err != nil || got.Histograms["other"] != hist {
					t.Fatalf("unrelated histogram lost, %v", err)
				}
			}
		})
	}
}
