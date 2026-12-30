package engine

import (
	"context"
	"slices"
	"testing"
)

func TestReturningEmptyColumns(t *testing.T) {
	for _, mode := range []string{"autocommit", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER)")
			mustExec(t, db, "INSERT INTO src VALUES (1,10)")
			if mode == "transaction" {
				mustExec(t, db, "BEGIN")
				defer db.AbortConnTransaction()
			}
			for _, stmt := range []string{
				"INSERT OR IGNORE INTO src VALUES (1,20),(1,30)",
				"UPDATE src SET v=30 WHERE id=99",
				"DELETE FROM src WHERE id=99",
			} {
				for _, projection := range []struct {
					sql  string
					want []string
				}{
					{"*", []string{"id", "v"}},
					{"v, id, v", []string{"v", "id", "v"}},
					{"id, *, v", []string{"id", "id", "v", "v"}},
					{"*, v", []string{"id", "v", "v"}},
					{"id, v+1", []string{"id", "expr_1"}},
				} {
					q := stmt + " RETURNING " + projection.sql
					rows, err := db.Query(ctx, q)
					if err != nil {
						t.Fatalf("%s: %v", q, err)
					}
					if got := rows.Columns(); !slices.Equal(got, projection.want) {
						t.Errorf("%s: got %v, want %v", q, got, projection.want)
					}
					if rows.Next() {
						t.Errorf("%s unexpectedly returned a row", q)
					}
					if err := rows.Close(); err != nil {
						t.Fatal(err)
					}
				}
			}
			if got := scalar(t, db, "SELECT v FROM src WHERE id=1"); got != "10" {
				t.Fatalf("unchanged value = %s, want 10", got)
			}
		})
	}
}

func TestReturningMixedProjection(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER)")
	for _, stmt := range []string{
		"INSERT INTO src VALUES (1,10),(2,20)",
		"UPDATE src SET v=v+1 WHERE id=1",
		"DELETE FROM src WHERE id=1",
	} {
		rows, err := db.Query(context.Background(), stmt+" RETURNING *, v*2, id, *, v+1")
		if err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
		want := []string{"id", "v", "expr_1", "id", "id", "v", "expr_4"}
		if got := rows.Columns(); !slices.Equal(got, want) {
			t.Fatalf("%s columns %v, want %v", stmt, got, want)
		}
		n := 0
		for rows.Next() {
			var id, v, twice, copyID, starID, starV, next int64
			if err := rows.Scan(&id, &v, &twice, &copyID, &starID, &starV, &next); err != nil {
				t.Fatal(err)
			}
			if id != copyID || id != starID || v != starV || twice != 2*v || next != v+1 {
				t.Fatalf("%s: misaligned values for id %d", stmt, id)
			}
			n++
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			t.Fatalf("%s returned no rows", stmt)
		}
	}
}
