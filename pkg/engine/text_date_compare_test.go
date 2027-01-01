package engine

import (
	"fmt"
	"strings"
	"testing"
)

// TestCharacterColumnsCompareDateTextsAsStrings: a character column
// holding '2024-01-02' and '2024-01-02 00:00:00' holds two different
// strings, as in MySQL, while a DATE still equals its midnight DATETIME.
// The engine compared date-shaped strings as dates everywhere: under a
// byte-wise collation (utf8mb4_bin, the embedded default) ORDER BY and
// GROUP BY put them as ties, a self join on the column paired them and
// IN found one in a list of the other. The expected rows are MySQL
// 8.4's.
func TestCharacterColumnsCompareDateTextsAsStrings(t *testing.T) {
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
		n := len(rows.Columns())
		var out []string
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
				if v == nil {
					parts[i] = "NULL"
				} else {
					parts[i] = fmt.Sprint(v)
				}
			}
			out = append(out, strings.Join(parts, "|"))
		}
		return strings.Join(out, ", ")
	}
	must("CREATE TABLE z (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_bin, c CHAR(2), d DATE, t DATETIME, u VARCHAR(20))")
	must(`INSERT INTO z VALUES
		(1, '2024-01-02 00:00:00', 'b', '2024-01-02', '2024-01-02 00:00:00', '2024-01-02 00:00:00'),
		(2, '2024-01-02', NULL, '2024-01-03', '2024-01-02 00:00:01', '2024-01-02'),
		(3, '2024-01-02', 'z', NULL, NULL, '2024-01-02')`)
	for _, tc := range []struct{ sql, want string }{
		{"SELECT s, c FROM z ORDER BY s, c DESC", "2024-01-02|z, 2024-01-02|NULL, 2024-01-02 00:00:00|b"},
		// u has no COLLATE: the embedded default, utf8mb4_bin.
		{"SELECT u, c FROM z ORDER BY u, c DESC", "2024-01-02|z, 2024-01-02|NULL, 2024-01-02 00:00:00|b"},
		{"SELECT s, c FROM z ORDER BY s COLLATE utf8mb4_bin, c DESC", "2024-01-02|z, 2024-01-02|NULL, 2024-01-02 00:00:00|b"},
		{"SELECT s, COUNT(*) FROM z GROUP BY s ORDER BY s", "2024-01-02|2, 2024-01-02 00:00:00|1"},
		{"SELECT DISTINCT s FROM z ORDER BY s", "2024-01-02, 2024-01-02 00:00:00"},
		{"SELECT a.id, b.id FROM z a JOIN z b ON a.s = b.s ORDER BY 1, 2", "1|1, 2|2, 2|3, 3|2, 3|3"},
		{"SELECT a.id, b.id FROM z a JOIN z b ON a.u = b.s ORDER BY 1, 2", "1|1, 2|2, 2|3, 3|2, 3|3"},
		{"SELECT id FROM z WHERE s IN ('2024-01-02') ORDER BY id", "2, 3"},
		{"SELECT id FROM z WHERE s NOT IN ('2024-01-03', '2024-01-02 00:00:00') ORDER BY id", "2, 3"},
		{"SELECT id FROM z WHERE s IN ('2024-01-02 00:00:00', NULL) ORDER BY id", "1"},
		{"SELECT * FROM (SELECT s, c FROM z LIMIT 10) w ORDER BY s, c DESC", "2024-01-02|z, 2024-01-02|NULL, 2024-01-02 00:00:00|b"},
		{"SELECT * FROM (SELECT a.s, a.c FROM z a JOIN z b ON a.id = b.id) w ORDER BY s, c DESC", "2024-01-02|z, 2024-01-02|NULL, 2024-01-02 00:00:00|b"},
		{"SELECT a.s, a.c FROM z a JOIN z b ON a.id = b.id ORDER BY a.s, a.c DESC", "2024-01-02|z, 2024-01-02|NULL, 2024-01-02 00:00:00|b"},
		// A DATE still equals its midnight DATETIME.
		{"SELECT a.id, b.id FROM z a JOIN z b ON a.d = b.t ORDER BY 1, 2", "1|1"},
		{"SELECT id FROM z WHERE d = t", "1"},
		{"SELECT id FROM z WHERE d IN ('2024-01-02 00:00:00') ORDER BY id", "1"},
		{"SELECT id FROM z WHERE t IN ('2024-01-02') ORDER BY id", "1"},
	} {
		if got := rowsOf(tc.sql); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.sql, got, tc.want)
		}
	}
}
