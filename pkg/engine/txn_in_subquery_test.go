package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// col IN (SELECT ...) inside a transaction used to add every key the
// transaction wrote to its candidates (O(writes) per statement); it now
// looks up the subquery's values like an IN list, the transaction's own
// rows coming from the pending index overlay. The rows a transaction
// inserted, moved to another value, or deleted must be seen as they are
// in the transaction, through the primary key and a secondary index.
func TestInSubqueryInTransactionSeesOwnWrites(t *testing.T) {
	ctx := context.Background()
	db, err := Open(t.TempDir()+"/db.cdb", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, g INT, KEY t_g (g))",
		"CREATE TABLE s (id INT PRIMARY KEY, x INT)",
		"INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
		"INSERT INTO s VALUES (1, 0), (3, 0), (5, 0), (2, 1)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, q := range []string{
		"INSERT INTO t VALUES (5, 5), (6, 3)",
		"UPDATE t SET g = 4 WHERE id = 3",
		"UPDATE t SET g = 5 WHERE id = 2",
		"DELETE FROM t WHERE id = 1",
	} {
		if _, err := tx.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(sql string) string {
		t.Helper()
		rows, err := tx.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(v))
		}
		return strings.Join(out, ",")
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM t WHERE id IN (SELECT id FROM s WHERE x = 0) ORDER BY id", "3,5"},
		{"SELECT id FROM t WHERE g IN (SELECT id FROM s WHERE x = 0) ORDER BY id", "2,5,6"},
		{"SELECT id FROM t WHERE g IN (SELECT id + 3 FROM s WHERE id = 1) ORDER BY id", "3"},
	} {
		if got := query(c.sql); got != c.want {
			t.Errorf("%s: got %s, want %s", c.sql, got, c.want)
		}
	}
	if _, err := tx.Exec(ctx, "UPDATE t SET g = g + 10 WHERE g IN (SELECT id FROM s WHERE x = 0)"); err != nil {
		t.Fatal(err)
	}
	if got := query("SELECT GROUP_CONCAT(CONCAT(id, ':', g) ORDER BY id) FROM t"); got != "2:15,3:4,5:15,6:13" {
		t.Errorf("after UPDATE ... IN (SELECT): %s", got)
	}
}
