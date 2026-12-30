package engine

import (
	"context"
	"strings"
	"testing"
)

func TestDoNothingTarget(t *testing.T) {
	for _, mode := range []string{"autocommit", "committed", "pending"} {
		t.Run(mode, func(t *testing.T) {
			db := openRegressionDB(t)
			defer db.Close()
			ctx := context.Background()
			mustExec(t, db, "CREATE TABLE dst(id INTEGER PRIMARY KEY, code INTEGER UNIQUE, v INTEGER CHECK (v>0))")
			if mode == "pending" {
				mustExec(t, db, "BEGIN")
			}
			mustExec(t, db, "INSERT INTO dst VALUES (1,10,5)")
			if mode == "committed" {
				mustExec(t, db, "BEGIN")
			}
			for _, tc := range []struct{ values, target, want string }{
				{"(1,20,5)", "(code)", "unique"},
				{"(2,10,5)", "(id)", "unique"},
				{"(2,20,-1)", "(id)", "check"},
				{"(2,20,-1)", "", "check"},
				{"(1,10,6)", "(code)", ""},
				{"(1,10,6)", "(id)", ""},
				{"(2,10,6)", "(code)", ""},
				{"(1,20,6)", "(id)", ""},
				{"(2,10,6)", "", ""},
				{"(2,20,6),(3,10,7)", "(id)", "unique"},
			} {
				q := "INSERT INTO dst VALUES " + tc.values + " ON CONFLICT" + tc.target + " DO NOTHING"
				_, err := db.Exec(ctx, q)
				if tc.want == "" && err != nil || tc.want != "" && (err == nil || !strings.Contains(strings.ToLower(err.Error()), tc.want)) {
					t.Errorf("%s expected %q, got %v", q, tc.want, err)
				}
			}
			mustExec(t, db, "INSERT IGNORE INTO dst VALUES (2,20,-1)")
			if mode != "autocommit" {
				mustExec(t, db, "COMMIT")
			}
			if got := queryRowsText(t, db, ctx, "SELECT * FROM dst ORDER BY id"); got != "1,10,5" {
				t.Fatalf("unexpected rows %q", got)
			}
		})
	}
}

func TestDoNothingCompositeTarget(t *testing.T) {
	db := openRegressionDB(t)
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, "CREATE TABLE dst(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER)")
	mustExec(t, db, "CREATE UNIQUE INDEX pair ON dst(a,b)")
	mustExec(t, db, "INSERT INTO dst VALUES (1,10,20)")
	for _, target := range []string{"a", "a,a", "id,id", "missing"} {
		q := "INSERT INTO dst VALUES (2,11,21) ON CONFLICT(" + target + ") DO NOTHING"
		if _, err := db.Exec(ctx, q); err == nil {
			t.Errorf("accepted %s", q)
		}
	}
	mustExec(t, db, "INSERT INTO dst VALUES (1,10,20),(3,10,20),(4,10,21) ON CONFLICT(B,a) DO NOTHING")
	if got := scalar(t, db, "SELECT SUM(id) FROM dst"); got != "5" {
		t.Fatalf("unexpected id sum %s", got)
	}
}
