package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// In a self-join where one copy is aliased and the other not (`FROM c x
// JOIN c ON c.k = x.k`), `c.col` names the unaliased copy, as in MySQL.
// A plain select column, a GROUP BY column and an aggregate argument
// resolved c by the table's name to the first (aliased) copy, and a WHERE
// condition on c narrowed the aliased main table through its index:
// Friendica's account-user-view (`contact ucontact JOIN contact`) gave
// every user's own contact id as their public one, so posts got the wrong
// author and statuses counts were 0.
func TestSelfJoinUnaliasedCopy(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE c (id INT PRIMARY KEY, k INT, u INT, n VARCHAR(5), KEY kk (k), KEY kn (n))",
		"INSERT INTO c VALUES (2, 7, 2, 'self'), (3, 7, 0, 'pub'), (4, 8, 3, 'b'), (5, 8, 0, 'bp')",
		"CREATE VIEW v AS SELECT x.id AS id, c.id AS pid FROM c x JOIN c ON c.k = x.k AND c.u = 0",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	check := func(q, want string) {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		n := len(rows.Columns())
		for rows.Next() {
			vals := make([]interface{}, n)
			ptrs := make([]interface{}, n)
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, n)
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, "|"))
		}
		if got := strings.Join(out, ";"); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	check("SELECT x.id, c.id, c.n FROM c x JOIN c ON c.k = x.k AND c.u = 0 ORDER BY x.id", "2|3|pub;3|3|pub;4|5|bp;5|5|bp")
	check("SELECT pid FROM v WHERE id = 2", "3")
	check("SELECT c.n, COUNT(*) FROM c x JOIN c ON c.k = x.k AND c.u = 0 GROUP BY c.n ORDER BY c.n", "bp|2;pub|2")
	check("SELECT MAX(c.id), MIN(x.id) FROM c x JOIN c ON c.k = x.k AND c.u = 0", "5|2")
	check("SELECT x.id FROM c x JOIN c ON c.k = x.k WHERE c.n = 'pub' ORDER BY x.id", "2;3")
}
