package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// LATERAL derived tables (MySQL 8.0.14+) failed to parse. Expected values
// are MySQL 8.4's.
func TestLateralDerivedTables(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE ld (did INT PRIMARY KEY, dname VARCHAR(20))")
	mustExec(t, db, ctx, "CREATE TABLE le (id INT PRIMARY KEY, name VARCHAR(20), did INT, sal INT)")
	mustExec(t, db, ctx, "INSERT INTO ld VALUES (1,'eng'),(2,'ops'),(3,'empty')")
	mustExec(t, db, ctx, "INSERT INTO le VALUES (1,'ann',1,9000),(2,'bob',1,7000),(3,'cid',2,5000),(4,'dan',2,4000)")
	const top = "(SELECT name FROM le WHERE le.did = d.did ORDER BY sal DESC LIMIT 1)"
	for _, tc := range []struct{ sql, want string }{
		{"SELECT d.dname, x.top FROM ld d, LATERAL (SELECT MAX(sal) top FROM le WHERE le.did = d.did) x ORDER BY d.did", "eng|9000;ops|5000;empty|NULL"},
		{"SELECT d.dname, x.name FROM ld d JOIN LATERAL " + top + " x ON TRUE ORDER BY d.did", "eng|ann;ops|cid"},
		{"SELECT d.dname, x.name FROM ld d LEFT JOIN LATERAL " + top + " x ON TRUE ORDER BY d.did", "eng|ann;ops|cid;empty|NULL"},
		{"SELECT d.dname, x.name, x.sal FROM ld d CROSS JOIN LATERAL (SELECT name, sal FROM le WHERE le.did = d.did ORDER BY sal LIMIT 2) AS x ORDER BY d.did, x.sal",
			"eng|bob|7000;eng|ann|9000;ops|dan|4000;ops|cid|5000"},
		{"SELECT d.*, x.* FROM ld d, LATERAL (SELECT COUNT(*) n, SUM(sal) s FROM le WHERE le.did = d.did) x ORDER BY d.did", "1|eng|2|16000;2|ops|2|9000;3|empty|0|NULL"},
		// A LATERAL column named like a column of the outer table.
		{"SELECT d.dname, x.did FROM ld d, LATERAL (SELECT did FROM le WHERE did = d.did LIMIT 1) x WHERE x.did > 1", "ops|2"},
		// Uncorrelated: an ordinary derived table.
		{"SELECT COUNT(*) FROM ld d, LATERAL (SELECT 1 one) x", "3"},
		// A comma after an explicit JOIN (it failed to parse).
		{"SELECT COUNT(*) FROM ld d JOIN le e ON e.did = d.did, LATERAL (SELECT e.sal * 2 dbl) x WHERE x.dbl > 10000", "2"},
		{"SELECT COUNT(*) FROM ld d JOIN le e ON e.did = d.did, ld d2 WHERE d2.did = 3", "4"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
