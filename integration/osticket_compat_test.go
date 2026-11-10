package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// osTicket's installer (found installing it against the server):
//   - it reads mysqli's insert_id after inserting rows with explicit
//     AUTO_INCREMENT ids and used 0 as their children's foreign keys:
//     MySQL's OK packet carries the explicit value (Result.OKInsertID),
//     while LAST_INSERT_ID() reports generated values only;
//   - under sql_mode=” it leaves out NOT NULL columns of composite
//     primary keys, which MySQL fills with implicit defaults;
//   - CREATE TABLE t (PRIMARY KEY (id)) CHARSET=utf8 AS SELECT ... kept
//     neither the key nor the table options.
func TestOsTicketInstallerShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	exec := func(q string) engine.Result {
		t.Helper()
		r, err := db.Exec(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return r
	}
	query := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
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
			var parts []string
			for _, v := range vals {
				parts = append(parts, strings.TrimSpace(strings.ReplaceAll(fmt.Sprint(v), "\n", " ")))
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return strings.Join(out, ";")
	}

	exec("CREATE TABLE t (id INT PRIMARY KEY AUTO_INCREMENT, v INT)")
	for _, c := range []struct {
		sql      string
		okID     int64
		lastSQL  string
		lastWant string
	}{
		{"INSERT INTO t SET id = 5, v = 1", 5, "SELECT LAST_INSERT_ID()", "0"},
		{"INSERT INTO t (v) VALUES (1)", 6, "SELECT LAST_INSERT_ID()", "6"},
		{"INSERT INTO t VALUES (10, 1), (11, 1)", 11, "SELECT LAST_INSERT_ID()", "6"},
		{"INSERT INTO t SET id = 10, v = 2 ON DUPLICATE KEY UPDATE v = 2", 10, "SELECT LAST_INSERT_ID()", "6"},
		{"REPLACE INTO t SET id = 50, v = 1", 50, "SELECT LAST_INSERT_ID()", "6"},
	} {
		r := exec(c.sql)
		if r.OKInsertID() != c.okID {
			t.Errorf("%s: OK insert id %d, want %d", c.sql, r.OKInsertID(), c.okID)
		}
		if got := query(c.lastSQL); got != c.lastWant {
			t.Errorf("%s: LAST_INSERT_ID() %s, want %s", c.sql, got, c.lastWant)
		}
	}

	exec("CREATE TABLE fc (file_id INT NOT NULL, chunk_id INT NOT NULL, d TEXT NOT NULL, PRIMARY KEY (file_id, chunk_id))")
	if _, err := db.Exec(ctx, "INSERT INTO fc SET file_id = 1, d = 'x'"); err == nil || !strings.Contains(err.Error(), "chunk_id") {
		t.Errorf("strict mode: omitted key column accepted (%v)", err)
	}
	exec("SET SESSION sql_mode = ''")
	exec("INSERT INTO fc SET file_id = 1, d = 'x'")
	if got := query("SELECT file_id, chunk_id, d FROM fc"); got != "1|0|x" {
		t.Errorf("non-strict omitted key column: %s", got)
	}

	exec("CREATE TABLE e (id INT PRIMARY KEY, object_id INT, v VARCHAR(10))")
	exec("INSERT INTO e VALUES (1, 10, 'a'), (2, 11, 'b')")
	exec("CREATE TABLE IF NOT EXISTS cd (PRIMARY KEY (oid)) DEFAULT CHARSET=utf8 AS SELECT e.object_id AS oid, MAX(e.v) AS sub FROM e GROUP BY e.object_id")
	exec("INSERT INTO cd SET sub = 'z', oid = 10 ON DUPLICATE KEY UPDATE sub = 'z'")
	if got := query("SELECT oid, sub FROM cd ORDER BY oid"); got != "10|z;11|b" {
		t.Errorf("CTAS key: %s", got)
	}
	show := query("SHOW CREATE TABLE cd")
	for _, want := range []string{"`oid` int NOT NULL", "PRIMARY KEY (`oid`)", "DEFAULT CHARSET=utf8mb3"} {
		if !strings.Contains(show, want) {
			t.Errorf("SHOW CREATE TABLE cd lacks %q: %s", want, show)
		}
	}
}
