package engine

import (
	"context"
	"slices"
	"strings"
	"testing"
)

func TestEmptyCTEInsertReturning(t *testing.T) {
	for _, sql := range []string{
		"INSERT INTO dst WITH q AS (SELECT id,v FROM src) SELECT id,v FROM q RETURNING *, v+1",
		"WITH q AS (SELECT id,v FROM src) INSERT INTO dst SELECT id,v FROM q RETURNING *, v+1",
	} {
		t.Run(sql, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER)")
			mustExec(t, db, "CREATE TABLE dst(k INTEGER PRIMARY KEY, v INTEGER)")
			check := func(populated bool) {
				t.Helper()
				rows, err := db.Query(ctx, sql)
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				if got := rows.Columns(); !slices.Equal(got, []string{"k", "v", "expr_1"}) {
					t.Fatalf("columns %v", got)
				}
				if populated {
					if !rows.Next() {
						t.Fatal("missing row after populating source")
					}
					var k, v, next int64
					if err := rows.Scan(&k, &v, &next); err != nil {
						t.Fatal(err)
					}
					if k != 1 || v != 10 || next != 11 {
						t.Fatalf("got %d %d %d", k, v, next)
					}
				}
				if rows.Next() || rows.Err() != nil {
					t.Fatalf("unexpected row or error: %v", rows.Err())
				}
			}
			check(false)
			if got := scalar(t, db, "SELECT COUNT(*) FROM dst"); got != "0" {
				t.Fatalf("empty source wrote %s rows", got)
			}
			mustExec(t, db, "INSERT INTO src VALUES (1,10)")
			check(true)
		})
	}
}

func TestEmptyCTEInsertValidation(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, "CREATE TABLE src(id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, db, "CREATE TABLE dst(id INTEGER PRIMARY KEY, v INTEGER)")
	mustExec(t, db, "BEGIN")
	defer db.AbortConnTransaction()
	mustExec(t, db, "INSERT INTO dst VALUES (9,99)")
	for _, tc := range []struct{ target, cols, want string }{
		{"absent", "id,v", "absent"},
		{"dst (id,missing)", "id,v", "missing"},
		{"dst (id,id)", "id,v", "specified twice"},
		{"dst", "id", "column count"},
		{"dst (id)", "id,v", "column count"},
	} {
		sql := "INSERT INTO " + tc.target + " WITH q AS (SELECT id,v FROM src) SELECT " + tc.cols + " FROM q"
		if _, err := db.Exec(ctx, sql); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %s", sql, err, tc.want)
		}
		if _, err := db.Query(ctx, sql+" RETURNING *"); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s RETURNING: got %v, want %s", sql, err, tc.want)
		}
	}
	mustExec(t, db, "COMMIT")
	if got := scalar(t, db, "SELECT id FROM dst"); got != "9" {
		t.Fatal(got)
	}
}
