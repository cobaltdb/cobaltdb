package engine

import (
	"context"
	"testing"
)

func TestUpsertGeneratedCandidate(t *testing.T) {
	for _, mode := range []string{"direct", "returning", "transaction"} {
		t.Run(mode, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			execAll(t, db, ctx,
				"CREATE TABLE dst(id INTEGER AUTO_INCREMENT PRIMARY KEY, code INTEGER DEFAULT 10 UNIQUE, n INTEGER, g INTEGER GENERATED ALWAYS AS (n*2) STORED, v INTEGER)",
				"INSERT INTO dst(id,code,n,v) VALUES (1,10,3,5)")
			if mode == "transaction" {
				mustExec(t, db, "BEGIN")
				defer db.AbortConnTransaction()
			}
			// The candidate gets id 2 and code 10. Only v changes on the existing row.
			q := "INSERT INTO dst(n) VALUES (7) ON CONFLICT(code) DO UPDATE SET v=excluded.id+excluded.g WHERE excluded.code=10"
			if mode == "direct" {
				mustExec(t, db, q)
			} else if got := queryRowsText(t, db, ctx, q+" RETURNING id,code,n,g,v"); got != "1,10,3,6,16" {
				t.Fatalf("returned %q", got)
			}
			if mode == "transaction" {
				mustExec(t, db, "COMMIT")
			}
			if got := queryRowsText(t, db, ctx, "SELECT * FROM dst"); got != "1,10,3,6,16" {
				t.Fatalf("stored %q", got)
			}
		})
	}
}

func TestUpsertGeneratedAfterTrigger(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	execAll(t, db, ctx,
		"CREATE TABLE dst(id INTEGER PRIMARY KEY, n INTEGER, g INTEGER GENERATED ALWAYS AS (n*2) STORED, v INTEGER)",
		"INSERT INTO dst(id,n,v) VALUES (1,3,5)",
		"CREATE TRIGGER adjust_n BEFORE INSERT ON dst FOR EACH ROW SET NEW.n = NEW.n + 1")
	q := "INSERT INTO dst(id,n) VALUES (1,7),(2,9) ON CONFLICT(id) DO UPDATE SET v=excluded.g RETURNING id,g,v"
	if got := queryRowsText(t, db, ctx, q); got != "1,6,16 2,20,<nil>" {
		t.Fatalf("returned %q", got)
	}
	if got := queryRowsText(t, db, ctx, "SELECT id,g,v FROM dst ORDER BY id"); got != "1,6,16 2,20,<nil>" {
		t.Fatalf("stored %q", got)
	}
}
