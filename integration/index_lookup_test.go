package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestCompositeUniqueIndexPrefixLookup: a WHERE on the first column of a
// composite UNIQUE index did a point lookup of that value alone, which
// matches no key ("value\x00rest"), so SELECT returned nothing, COUNT(*)
// said 0 and UPDATE/DELETE silently changed nothing.
func TestCompositeUniqueIndexPrefixLookup(t *testing.T) {
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "ix.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			for _, s := range []string{
				"CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT, v INTEGER DEFAULT 0)",
				"CREATE UNIQUE INDEX t_ab ON t (a, b)",
				"INSERT INTO t (id, a, b) VALUES (1, 7, 'x'), (2, 7, 'y'), (3, 8, 'x'), (4, 9, 'z')",
			} {
				mustExec(t, db, ctx, s)
			}
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"select prefix", "SELECT id FROM t WHERE a = 7 ORDER BY id", "1;2"},
				{"count prefix", "SELECT COUNT(*) FROM t WHERE a = 7", "2"},
				{"full key", "SELECT id FROM t WHERE a = 7 AND b = 'y'", "2"},
				{"value first", "SELECT id FROM t WHERE 8 = a", "3"},
			})
			res, err := db.Exec(ctx, "UPDATE t SET v = v + 1 WHERE a = ?", 7)
			if err != nil || res.RowsAffected != 2 {
				t.Fatalf("UPDATE WHERE a = 7: affected %d, %v; want 2", res.RowsAffected, err)
			}
			mustExec(t, db, ctx, "BEGIN")
			res, err = db.Exec(ctx, "DELETE FROM t WHERE a = 9")
			if err != nil || res.RowsAffected != 1 {
				t.Fatalf("DELETE WHERE a = 9: affected %d, %v; want 1", res.RowsAffected, err)
			}
			mustExec(t, db, ctx, "COMMIT")
			runCases(t, db, ctx, []struct{ name, sql, want string }{
				{"after writes", "SELECT id, v FROM t ORDER BY id", "1|1;2|1;3|0"},
			})
			if _, err := db.Exec(ctx, "INSERT INTO t (id, a, b) VALUES (5, 7, 'x')"); err == nil {
				t.Error("duplicate (a, b) accepted")
			}
		})
	}
}

// TestAsOfIgnoresIndexes: indexes list live rows only, so an AS OF query
// answered through an index missed rows deleted after its time.
func TestAsOfIgnoresIndexes(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)")
	mustExec(t, db, ctx, "CREATE INDEX t_g ON t (g)")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, 7), (2, 8)")
	time.Sleep(1100 * time.Millisecond) // AS OF has one-second resolution
	before := time.Now().UTC().Format(time.RFC3339)
	time.Sleep(1100 * time.Millisecond)
	mustExec(t, db, ctx, "DELETE FROM t WHERE id = 1")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"as of select", fmt.Sprintf("SELECT id FROM t AS OF '%s' WHERE g = 7", before), "1"},
		{"as of count", fmt.Sprintf("SELECT COUNT(*) FROM t AS OF '%s' WHERE g = 7", before), "1"},
		{"now", "SELECT COUNT(*) FROM t WHERE g = 7", "0"},
	})
}
