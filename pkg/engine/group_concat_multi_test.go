package engine

import (
	"context"
	"fmt"
	"testing"
)

// MySQL's GROUP_CONCAT takes several expressions, concatenated per row
// (a row with a NULL among them is skipped), before ORDER BY and
// SEPARATOR: GROUP_CONCAT(id, ':', name ORDER BY id). The parser took a
// single expression before ORDER BY and failed with "expected ), got
// ORDER". The two-argument form without ORDER BY or SEPARATOR keeps
// SQLite's GROUP_CONCAT(x, separator). Results are MySQL 8.4's.
func TestGroupConcatSeveralExpressions(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE g (id INT PRIMARY KEY, a VARCHAR(5), b INT)",
		"INSERT INTO g VALUES (1,'x',3),(2,'y',NULL),(3,'z',1)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT GROUP_CONCAT(id, ':', a ORDER BY id DESC) FROM g", "3:z,2:y,1:x"},
		{"SELECT GROUP_CONCAT(id, a, b) FROM g", "1x3,3z1"},
		{"SELECT GROUP_CONCAT(a, b ORDER BY b SEPARATOR ';') FROM g", "z1;x3"},
		{"SELECT GROUP_CONCAT(DISTINCT a, 'q' ORDER BY a) FROM g", "xq,yq,zq"},
		{"SELECT GROUP_CONCAT(a ORDER BY id SEPARATOR '|') FROM g", "x|y|z"},
		{"SELECT GROUP_CONCAT(a, '-') FROM g", "x-y-z"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		var v interface{}
		if rows.Next() {
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
		}
		rows.Close()
		if got := fmt.Sprint(v); got != c.want {
			t.Errorf("%s: got %s, want %s", c.sql, got, c.want)
		}
	}
}
