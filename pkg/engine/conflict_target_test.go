package engine

import (
	"context"
	"strings"
	"testing"
)

func TestConflictTargetValidation(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE src(a INTEGER,b INTEGER,c INTEGER)",
		"CREATE TABLE dst(id INTEGER PRIMARY KEY,g INTEGER,v INTEGER)",
		"CREATE INDEX by_group ON dst(g)",
		"INSERT INTO dst VALUES (1,7,10),(2,7,20)",
		"BEGIN")
	defer db.AbortConnTransaction()
	for _, tc := range []struct{ sql, want string }{
		{"INSERT INTO dst SELECT a FROM src ON CONFLICT(id) DO UPDATE SET v=99", "column count"},
		{"INSERT INTO dst(id,bad,v) WITH q AS (SELECT * FROM src) SELECT * FROM q ON CONFLICT(id) DO UPDATE SET v=99", "bad"},
		{"INSERT INTO dst(id,ID,v) SELECT * FROM src ON CONFLICT(id) DO UPDATE SET v=99", "specified twice"},
		{"INSERT INTO dst VALUES (3,7,30) ON CONFLICT(id) DO UPDATE SET bad=99", "bad"},
		{"INSERT INTO dst VALUES (1,7,30) ON CONFLICT(g) DO UPDATE SET v=99", "unique key"},
		{"INSERT INTO dst VALUES (3,7,30),(1,7,40) ON CONFLICT(g) DO UPDATE SET v=99", "unique key"},
		{"INSERT INTO dst SELECT * FROM src ON CONFLICT(missing) DO UPDATE SET v=99", "unique key"},
	} {
		if _, err := db.Exec(ctx, tc.sql); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %s", tc.sql, err, tc.want)
		}
	}
	execAll(t, db, ctx, "COMMIT")
	if got := queryRowsText(t, db, ctx, "SELECT * FROM dst ORDER BY id"); got != "1,7,10 2,7,20" {
		t.Fatalf("invalid upsert changed rows: %s", got)
	}
}

func TestConflictTargetComposite(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE dst(id INTEGER PRIMARY KEY,g INTEGER,k INTEGER,v INTEGER)",
		"CREATE UNIQUE INDEX pair_key ON dst(g,k)",
		"INSERT INTO dst VALUES (1,7,2,10),(2,7,3,20)")
	for _, target := range []string{"g", "k", "g,G", "g,v"} {
		q := "INSERT INTO dst VALUES (1,7,2,99) ON CONFLICT(" + target + ") DO UPDATE SET v=99"
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "unique key") {
			t.Errorf("%s: %v", q, err)
		}
	}
	mustExec(t, db, "INSERT INTO dst VALUES (3,7,2,42) ON CONFLICT(K,g) DO UPDATE SET v=excluded.v")
	if got := queryRowsText(t, db, ctx, "SELECT id,v FROM dst ORDER BY id"); got != "1,42 2,20" {
		t.Fatalf("composite conflict updated %s", got)
	}
}
