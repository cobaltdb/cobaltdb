package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// ALTER TABLE ... ADD COLUMN of a generated column was refused ("declare it
// in CREATE TABLE"), so a migration adding one failed. MySQL computes it for
// the existing rows; later writes keep it current, and it can be indexed.
// Results are MySQL 8.4's.
func TestAlterTableAddGeneratedColumn(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(dir+"/db.cdb", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, email VARCHAR(50), qty INT)",
		"INSERT INTO u VALUES (1, 'A@x.com', 2), (2, 'b@x.com', NULL)",
		"ALTER TABLE u ADD COLUMN full_email VARCHAR(60) GENERATED ALWAYS AS (CONCAT(email, '!')) VIRTUAL",
		"ALTER TABLE u ADD COLUMN dbl INT AS (qty * 2) STORED AFTER qty",
		"CREATE INDEX u_dbl ON u (dbl)",
		"INSERT INTO u (id, email, qty) VALUES (3, 'c@x.com', 5)",
		"UPDATE u SET qty = 10 WHERE id = 1",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	query := func(db *DB, sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatal(sql, err)
		}
		defer rows.Close()
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	const want = "1 A@x.com 10 20 A@x.com!|2 b@x.com <nil> <nil> b@x.com!|3 c@x.com 5 10 c@x.com!"
	if got := query(db, "SELECT * FROM u ORDER BY id"); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if got := query(db, "SELECT id FROM u WHERE dbl = 10"); got != "3" {
		t.Errorf("index on the added column: %s", got)
	}
	if _, err := db.Exec(ctx, "UPDATE u SET dbl = 1"); err == nil {
		t.Error("a value written to the generated column was accepted")
	}
	db.Close()
	db, err = Open(dir+"/db.cdb", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(ctx, "INSERT INTO u (id, email, qty) VALUES (4, 'd@x.com', 1)"); err != nil {
		t.Fatal(err)
	}
	if got := query(db, "SELECT dbl, full_email FROM u WHERE id = 4"); got != "2 d@x.com!" {
		t.Errorf("after reopen: %s", got)
	}
}
