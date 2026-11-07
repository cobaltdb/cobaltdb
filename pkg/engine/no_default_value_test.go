package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// An INSERT that left out a NOT NULL column without a default failed like
// an explicit NULL ("cannot be null", MySQL 1048). MySQL reports 1364,
// "Field 'c' doesn't have a default value". Rows refused by their column
// checks also consumed AUTO_INCREMENT values, so the next row skipped
// ids. MySQL does not consume an id for NOT NULL, CHECK or size failures,
// but does for duplicate keys. Results are MySQL 8.4's.
func TestInsertNoDefaultValueAndAutoIncrement(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	exec := func(q string) error {
		_, err := db.Exec(ctx, q)
		return err
	}
	for _, q := range []string{
		"CREATE TABLE nn (id INT PRIMARY KEY AUTO_INCREMENT, name VARCHAR(10) NOT NULL, note VARCHAR(10) NOT NULL DEFAULT 'x', n INT NOT NULL)",
		"CREATE TABLE ai (id INT PRIMARY KEY AUTO_INCREMENT, u VARCHAR(5) UNIQUE, c INT CHECK (c > 0))",
	} {
		if err := exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, wantErr string }{
		{"INSERT INTO nn (name) VALUES ('a')", "Field 'n' doesn't have a default value"},
		{"INSERT INTO nn (n) VALUES (1)", "Field 'name' doesn't have a default value"},
		{"INSERT INTO nn (name, n) VALUES (NULL, 1)", "cannot be null"},
		{"INSERT INTO nn (name, n) VALUES ('a', 1)", ""},
		{"INSERT INTO nn VALUES (NULL, 'b', 'y', 2)", ""},
		{"INSERT INTO nn SET name = 'c'", "Field 'n' doesn't have a default value"},
		{"INSERT INTO nn (name) SELECT 'e'", "Field 'n' doesn't have a default value"},
		{"INSERT INTO ai (u, c) VALUES ('a', 1)", ""},
		{"INSERT INTO ai (u, c) VALUES ('a', 1)", "duplicate"},
		{"INSERT INTO ai (u, c) VALUES ('b', -1)", "CHECK"},
		{"INSERT INTO ai (u, c) VALUES ('toolong', 1)", "too long"},
		{"INSERT INTO ai (u, c) VALUES ('c', 1)", ""},
	} {
		err := exec(c.sql)
		switch {
		case c.wantErr == "" && err != nil:
			t.Errorf("%s: %v", c.sql, err)
		case c.wantErr != "" && (err == nil || !strings.Contains(err.Error(), c.wantErr)):
			t.Errorf("%s: error %v, want %q", c.sql, err, c.wantErr)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, name FROM nn ORDER BY id", "1 a|2 b"},
		{"SELECT id, u FROM ai ORDER BY id", "1 a|3 c"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for rows.Next() {
			var a, b interface{}
			if err := rows.Scan(&a, &b); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(a, " ", b))
		}
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s: got %s, want %s", c.sql, got, c.want)
		}
	}
}
