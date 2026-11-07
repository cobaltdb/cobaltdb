package integration

import (
	"strings"
	"testing"
)

// A SET value in a number context is its bit mask (member k is bit k-1),
// and a number written to a SET column names members by its bits, as in
// MySQL. The value was used as text: s + 0 was 0, s & 2 matched nothing
// and INSERT of 5 stored '5'. Expected results are MySQL 8.4's.
func TestSetColumnNumberContext(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, s SET('x','y','z'))",
		"INSERT INTO t (s) VALUES ('x,z'),('y'),(''),('x,y,z'),(NULL)",
		"INSERT INTO t (s) VALUES (5), (0), (7)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO t (s) VALUES (8)"); err == nil || !strings.Contains(err.Error(), "Data truncated") {
		t.Errorf("INSERT of 8 into a 3-member SET: err = %v", err)
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT id, s + 0, s, s & 2 FROM t ORDER BY id",
			"1|5|x,z|0;2|2|y|2;3|0||0;4|7|x,y,z|2;5|NULL|NULL|NULL;6|5|x,z|0;7|0||0;8|7|x,y,z|2"},
		{"SELECT id FROM t WHERE s & 2 ORDER BY id", "2;4;8"},
		{"SELECT id FROM t WHERE s = 5 ORDER BY id", "1;6"},
		{"SELECT id FROM t WHERE s = 'x,z' ORDER BY id", "1;6"},
		{"SELECT id FROM t WHERE s > 3 ORDER BY id", "1;4;6;8"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.q, got, tc.want)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE t SET s = 6 WHERE id = 3"); err != nil {
		t.Fatal(err)
	}
	if got := rowsToStr(t, db, ctx, "SELECT s FROM t WHERE id = 3"); got != "y,z" {
		t.Errorf("UPDATE SET s = 6 stored %q, want y,z", got)
	}
}
