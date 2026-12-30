package engine

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestUpsertReturning(t *testing.T) {
	for _, mode := range []string{"autocommit", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE dst(id INTEGER PRIMARY KEY, code INTEGER UNIQUE, v INTEGER)")
			mustExec(t, db, "CREATE TABLE src(a INTEGER, b INTEGER, c INTEGER)")
			mustExec(t, db, "INSERT INTO dst VALUES (1,10,5),(2,20,50)")
			if mode == "transaction" {
				mustExec(t, db, "BEGIN")
				defer db.AbortConnTransaction()
			}
			q := "INSERT INTO dst VALUES (1,10,7),(3,30,9),(2,20,99) ON CONFLICT(id) DO UPDATE SET v=excluded.v WHERE v<20 RETURNING id,v+1"
			if got := queryRowsText(t, db, ctx, q); got != "1,8 3,10" {
				t.Fatalf("mixed result %q", got)
			}
			for _, src := range []string{"VALUES (2,20,99)", "SELECT a,b,c FROM src"} {
				rows, err := db.Query(ctx, "INSERT INTO dst "+src+" ON CONFLICT(id) DO UPDATE SET v=42 WHERE v<20 RETURNING *")
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(rows.Columns(), []string{"id", "code", "v"}) || rows.Next() {
					t.Errorf("expected empty result with table columns, got %v", rows.Columns())
				}
				rows.Close()
			}
			for _, tc := range []struct{ body, want string }{
				{"VALUES (4,40,9) ON CONFLICT(v) DO UPDATE SET v=42", "target"},
				{"VALUES (4,40,9) ON CONFLICT(id) DO UPDATE SET bad=42", "bad"},
				{"VALUES (4,40,9),(5,20,3) ON CONFLICT(id) DO UPDATE SET v=42", "unique"},
			} {
				rows, err := db.Query(ctx, "INSERT INTO dst "+tc.body+" RETURNING *")
				if rows != nil {
					rows.Close()
				}
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), tc.want) {
					t.Fatalf("%s expected %s, got %v", tc.body, tc.want, err)
				}
			}
			if mode == "transaction" {
				mustExec(t, db, "COMMIT")
			}
			if got := queryRowsText(t, db, ctx, "SELECT * FROM dst ORDER BY id"); got != "1,10,7 2,20,50 3,30,9" {
				t.Fatalf("stored rows %q", got)
			}
		})
	}
}
