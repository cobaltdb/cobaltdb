package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// Procedure parameters were substituted only in the top-level WHERE, SET
// and VALUES of a body statement, so a parameter inside a subquery, a
// derived table, a JOIN condition or an INSERT ... SELECT stayed a column
// reference: `(SELECT COUNT(*) FROM o WHERE o.amt > lim)` failed with
// "column not found: lim". Parameters are case-insensitive and take
// precedence over a column of the same name (`o.cid = cid` reads the
// parameter), as in MySQL; the results are MySQL 8.4's.
func TestProcedureParamsInSubqueries(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(fmt.Sprintf("disk=%v", disk), func(t *testing.T) {
			ctx := context.Background()
			path := ":memory:"
			if disk {
				path = filepath.Join(t.TempDir(), "t.db")
			}
			db, err := Open(path, DefaultOptions())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			for _, q := range []string{
				"CREATE TABLE o (id INT PRIMARY KEY, cid INT, amt INT)",
				"CREATE TABLE lg (id INT PRIMARY KEY AUTO_INCREMENT, ev VARCHAR(10), k INT, n INT, s INT)",
				"INSERT INTO o VALUES (1, 7, 10), (2, 7, 20), (3, 7, 5), (4, 8, 1), (5, 7, 30), (6, 8, 3)",
				"CREATE PROCEDURE p1(IN cid INT, IN lim INT) BEGIN INSERT INTO lg (ev, k, n, s) VALUES ('p', cid, (SELECT COUNT(*) FROM o WHERE o.cid = cid AND o.amt > lim), (SELECT SUM(amt) FROM o WHERE o.cid = cid)); END",
				"CREATE PROCEDURE p2(IN c INT) BEGIN UPDATE o SET amt = amt + (SELECT COUNT(*) FROM lg WHERE lg.k = c) WHERE o.cid = c; INSERT INTO lg (ev, k, n, s) SELECT 'q', c, COUNT(*), SUM(amt) FROM o WHERE o.cid = c AND EXISTS (SELECT 1 FROM o o3 WHERE o3.cid = c AND o3.amt > 20); END",
				"CREATE PROCEDURE p3(IN Lim INT) BEGIN INSERT INTO lg (ev, k, n, s) SELECT 'j', o.cid, o.id, t.m FROM o JOIN (SELECT cid, MAX(amt) m FROM o WHERE amt > lim GROUP BY cid) t ON t.cid = o.cid AND o.amt = t.m + LIM - lim ORDER BY o.cid; END",
				"CALL p1(7, 6)",
				"CALL p1(8, 0)",
				"CALL p2(7)",
				"CALL p3(2)",
			} {
				if _, err := db.Exec(ctx, q); err != nil {
					t.Fatal(q, err)
				}
			}
			for _, c := range []struct{ sql, want string }{
				{"SELECT ev, k, n, s FROM lg ORDER BY id", "p:7:3:65 p:8:2:4 q:7:4:69 j:7:5:31 j:8:6:3"},
				{"SELECT 'o', id, amt, 0 FROM o ORDER BY id", "o:1:11:0 o:2:21:0 o:3:6:0 o:4:1:0 o:5:31:0 o:6:3:0"},
			} {
				rows, err := db.Query(ctx, c.sql)
				if err != nil {
					t.Fatal(c.sql, err)
				}
				var out []string
				for rows.Next() {
					var a, b, x, y interface{}
					if err := rows.Scan(&a, &b, &x, &y); err != nil {
						t.Fatal(err)
					}
					out = append(out, fmt.Sprintf("%v:%v:%v:%v", a, b, x, y))
				}
				rows.Close()
				if got := strings.Join(out, " "); got != c.want {
					t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
				}
			}
		})
	}
}
