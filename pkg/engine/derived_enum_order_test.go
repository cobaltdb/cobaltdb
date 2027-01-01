package engine

import (
	"fmt"
	"strings"
	"testing"
)

// TestDerivedEnumColumnsSortByPosition: an ENUM or SET column read as it
// is by a derived table, a CTE or a join keeps its type, so ORDER BY
// sorts it by member position (bit mask) and arithmetic reads the
// position, as in MySQL. A set operation column stays an ENUM beside
// NULL only; beside another column, another ENUM included, it is a
// string. The expected rows are MySQL 8.4's.
func TestDerivedEnumColumnsSortByPosition(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	must := func(sql string) {
		t.Helper()
		if _, err := db.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	rowsOf := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			if v == nil {
				out = append(out, "NULL")
			} else {
				out = append(out, fmt.Sprint(v))
			}
		}
		return strings.Join(out, " ")
	}
	must("CREATE TABLE z (id INT PRIMARY KEY, e ENUM('x','yy','a'), e2 ENUM('x','b'), st SET('b','a'))")
	must("INSERT INTO z VALUES (1, 'x', 'b', 'a'), (2, 'yy', 'x', 'b'), (3, 'a', NULL, 'a,b'), (4, NULL, 'b', NULL)")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT * FROM (SELECT e FROM z) w ORDER BY 1 DESC", "a yy x NULL"},
		{"SELECT c0 FROM (SELECT e AS c0 FROM z LIMIT 10) w ORDER BY c0 DESC", "a yy x NULL"},
		{"SELECT * FROM (SELECT NULL AS c0 FROM z UNION SELECT e FROM z) w ORDER BY 1 DESC", "a yy x NULL"},
		{"SELECT * FROM (SELECT e AS c0 FROM z UNION SELECT NULL FROM z) w ORDER BY 1 DESC", "a yy x NULL"},
		{"WITH w AS (SELECT e FROM z UNION SELECT NULL) SELECT * FROM w ORDER BY 1", "NULL x yy a"},
		{"SELECT a.e FROM z a JOIN z b ON a.id = b.id ORDER BY a.e DESC", "a yy x NULL"},
		{"SELECT * FROM (SELECT st FROM z) w ORDER BY 1", "NULL b a b,a"},
		{"SELECT c0 + 0 FROM (SELECT id, e AS c0 FROM z) w ORDER BY id", "1 2 3 NULL"},
		// Beside another column the set operation column is a string.
		{"SELECT * FROM (SELECT e AS c0 FROM z UNION ALL SELECT e FROM z) w ORDER BY 1 DESC", "yy yy x x a a NULL NULL"},
		{"SELECT * FROM (SELECT e AS c0 FROM z UNION SELECT e2 FROM z) w ORDER BY 1 DESC", "yy x b a NULL"},
		{"SELECT * FROM (SELECT LOWER(e) AS c0 FROM z) w ORDER BY 1 DESC", "yy x a NULL"},
	} {
		if got := rowsOf(tc.sql); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.sql, got, tc.want)
		}
	}
}
