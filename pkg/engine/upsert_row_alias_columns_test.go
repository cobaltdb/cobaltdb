package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL 8.0.19's row alias may rename the proposed row's columns:
// INSERT ... VALUES (...) AS x(kk, vv) ON DUPLICATE KEY UPDATE v = vv.
// It may also follow INSERT ... SET. Both failed to parse ("column aliases
// for the inserted row are not supported", "unexpected token after
// statement: AS"). Results are MySQL 8.4's.
func TestUpsertRowAliasColumnsAndSet(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE kv (k VARCHAR(10) PRIMARY KEY, v INT, n INT DEFAULT 0)",
		"INSERT INTO kv VALUES ('a', 1, 0), ('b', 2, 0)",
		"INSERT INTO kv VALUES ('a', 10, 0) AS new ON DUPLICATE KEY UPDATE v = new.v + kv.v, n = kv.n + 1",
		"INSERT INTO kv (k, v) VALUES ('b', 5), ('c', 7) AS x(kk, vv) ON DUPLICATE KEY UPDATE v = vv",
		"INSERT INTO kv (k, v) VALUES ('c', 1) ON DUPLICATE KEY UPDATE v = VALUES(v) + 100",
		"INSERT INTO kv SET k = 'd', v = 4 ON DUPLICATE KEY UPDATE v = 0",
		"INSERT INTO kv SET k = 'd', v = 4 AS z ON DUPLICATE KEY UPDATE v = z.v * 2",
		"INSERT INTO kv VALUES ('e', 3, 3), ('a', 1, 1) AS r(rk, rv, rn) ON DUPLICATE KEY UPDATE n = rn + r.rv, v = kv.v - 1",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT k, v, n FROM kv ORDER BY k")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var k, v, n interface{}
		if err := rows.Scan(&k, &v, &n); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprint(k, " ", v, " ", n))
	}
	if got, want := strings.Join(out, "|"), "a 10 2|b 5 0|c 101 0|d 8 0|e 3 3"; got != want {
		t.Errorf("got %s\nwant %s", got, want)
	}
}
