package engine

import "testing"

// Every WITH ROLLUP level meets its rows in the order MySQL 8.4 groups
// them: sorted by the whole GROUP BY list, or in an index's key order
// when one leads with it, so GROUP_CONCAT without ORDER BY (and floating
// sums) agree at the subtotals and the grand total.
func TestRollupLevelsReadRowsInGroupOrder(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE ro (id INT PRIMARY KEY, g INT, h INT, s VARCHAR(5), KEY kg (g))",
		"INSERT INTO ro VALUES (1, 2, 1, 'a'), (2, 1, 2, 'b'), (3, 2, 1, 'c'), (4, 1, 1, 'd'), (5, NULL, 2, 'e')",
		"CREATE TABLE ro2 (id INT PRIMARY KEY, g INT, h INT, s VARCHAR(5))",
		"INSERT INTO ro2 SELECT * FROM ro",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT g, GROUP_CONCAT(s) FROM ro GROUP BY g WITH ROLLUP", "<nil>,e 1,b,d 2,a,c <nil>,e,b,d,a,c"},
		{"SELECT g, h, GROUP_CONCAT(s) FROM ro2 GROUP BY g, h WITH ROLLUP",
			"<nil>,2,e <nil>,<nil>,e 1,1,d 1,2,b 1,<nil>,d,b 2,1,a,c 2,<nil>,a,c <nil>,<nil>,e,d,b,a,c"},
		{"SELECT h AS x, GROUP_CONCAT(s), SUM(id) FROM ro2 GROUP BY x WITH ROLLUP", "1,a,c,d,8 2,b,e,7 <nil>,a,c,d,b,e,15"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
	// A WHERE on other columns filters the index scan; one on the primary
	// key reads its range and sorts it (ties as std::sort leaves them).
	for _, s := range []string{
		"INSERT INTO ro SELECT id + 5, 3 - g, h, CHAR(ASCII(s) + 5) FROM ro",
		"INSERT INTO ro SELECT id + 10, g, 3 - h, CHAR(ASCII(s) + 10) FROM ro",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT g, GROUP_CONCAT(s) FROM ro WHERE h > 1 GROUP BY g WITH ROLLUP",
			"<nil>,e,j 1,b,n,p,r 2,g,k,m,s <nil>,e,j,b,n,p,r,g,k,m,s"},
		{"SELECT g, GROUP_CONCAT(s) FROM ro WHERE id > 2 GROUP BY g WITH ROLLUP",
			"<nil>,t,e,o,j 1,l,r,p,n,h,f,d 2,k,c,m,i,g,q,s <nil>,t,e,o,j,l,r,p,n,h,f,d,k,c,m,i,g,q,s"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}
