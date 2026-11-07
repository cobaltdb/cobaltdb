package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// An aggregate query without GROUP BY returns one row even when no row
// matches; its non-aggregate items were all NULL there, constants
// included, so `INSERT INTO log SELECT 'q', 8, COUNT(*) ... WHERE ...`
// wrote NULL for 'q' and 8. MySQL evaluates them with every column NULL;
// the expected rows are MySQL 8.4's.
func TestEmptyAggregateKeepsConstants(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE o (id INT PRIMARY KEY, cid INT, amt INT)",
		"CREATE TABLE lg (id INT PRIMARY KEY AUTO_INCREMENT, ev VARCHAR(10), k INT, n INT, s INT)",
		"INSERT INTO o VALUES (1, 7, 10)",
		"INSERT INTO lg (ev, k, n, s) SELECT 'q', 8, COUNT(*), SUM(amt) FROM o WHERE o.cid = 8",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT ev, k, n, s FROM lg", "[q 8 0 <nil>]"},
		{"SELECT 'r', 1 + 2, COUNT(*), MAX(amt) FROM o WHERE 1 = 0", "[r 3 0 <nil>]"},
		{"SELECT COUNT(*), 'x', UPPER('a') FROM o WHERE amt > 100", "[0 x A]"},
		{"SELECT cid, COUNT(*) FROM o WHERE amt > 100", "[<nil> 0]"},
		{"SELECT COALESCE(MAX(amt), -1), COALESCE(cid, 'none'), 7 * 6 FROM o WHERE amt > 100", "[-1 none 42]"},
		{"SELECT 'j', COUNT(*), SUM(o2.amt) FROM o JOIN o o2 ON o2.id = o.id WHERE o.amt > 100", "[j 0 <nil>]"},
		{"SELECT 'd', COUNT(*), MAX(t.amt) FROM (SELECT * FROM o WHERE amt > 100) t", "[d 0 <nil>]"},
		{"SELECT 'h', COUNT(*) FROM o WHERE amt > 100 HAVING COUNT(*) = 0", "[h 0]"},
		{"SELECT 'g', COUNT(*) FROM o WHERE amt > 100 GROUP BY cid", ""},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		var out []string
		cols := rows.Columns()
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(vals))
		}
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
