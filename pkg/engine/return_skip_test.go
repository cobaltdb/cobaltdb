package engine

import (
	"context"
	"strings"
	"testing"
)

func TestReturningSkippedRows(t *testing.T) {
	for _, mode := range []string{"autocommit", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE dst(id INTEGER PRIMARY KEY, v INTEGER)")
			mustExec(t, db, "INSERT INTO dst VALUES (1,10)")
			if mode == "transaction" {
				mustExec(t, db, "BEGIN")
				defer db.AbortConnTransaction()
			}
			for _, stmt := range []string{
				"INSERT INTO dst VALUES (1,20) ON CONFLICT(id) DO NOTHING",
				"INSERT INTO dst VALUES (2,20),(1,30) ON CONFLICT(id) DO NOTHING",
				"UPDATE dst SET v=20 WHERE id=9",
				"UPDATE dst SET v=20 WHERE id=1",
				"DELETE FROM dst WHERE id=9",
				"DELETE FROM dst WHERE id=1",
			} {
				for _, projection := range []string{"missing", "id, missing+1", "dst.missing", "COALESCE(v,missing)"} {
					q := stmt + " RETURNING " + projection
					rows, err := db.Query(ctx, q)
					if rows != nil {
						rows.Close()
					}
					if err == nil || !strings.Contains(err.Error(), "missing") {
						t.Fatalf("%s expected unknown column, got %v", q, err)
					}
				}
			}
			if got := queryRowsText(t, db, ctx, "SELECT * FROM dst"); got != "1,10" {
				t.Fatalf("invalid projection changed rows: %s", got)
			}
			q := "INSERT INTO dst VALUES (1,20),(2,30),(1,40) ON CONFLICT(id) DO NOTHING RETURNING dst.id, v+1"
			if got := queryRowsText(t, db, ctx, q); got != "2,31" {
				t.Fatalf("mixed insert returned %q", got)
			}
			if got := queryRowsText(t, db, ctx, q); got != "" {
				t.Fatalf("skipped rows returned %q", got)
			}
			if got := scalar(t, db, "SELECT SUM(v) FROM dst"); got != "40" {
				t.Fatalf("stored sum %s", got)
			}
		})
	}
}
