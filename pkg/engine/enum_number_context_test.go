package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// In a number context an ENUM value is its position:
// - st + 0 is 2 for the second value;
// - st = 2 and st IN (1, 3) compare positions;
// - a number written to an ENUM column stores the value at that position.
// CobaltDB used the value's text (st + 0 was 0, st = 2 matched nothing)
// and refused the number on write.
//
// A comparison of a utf8mb4_bin column with a case-insensitive one folded;
// in MySQL the binary collation wins. This holds in WHERE and in hash
// joins.
//
// Results are MySQL 8.4's.
func TestEnumNumberContextAndBinaryCollationWins(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE e (id INT PRIMARY KEY, st ENUM('new','paid','shipped'), b VARCHAR(5) COLLATE utf8mb4_bin, c VARCHAR(5) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO e VALUES (1,'paid','A','a'),(2,'new','a','a'),(3,'shipped','B','b'),(4,NULL,'b','B')",
		"INSERT INTO e VALUES (5, 2, 'x', 'x')",
		"CREATE TABLE jb (id INT PRIMARY KEY, b VARCHAR(5) COLLATE utf8mb4_bin)",
		"CREATE TABLE jc (id INT PRIMARY KEY, c VARCHAR(5) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO jb VALUES (1,'A'),(2,'a'),(3,'B')",
		"INSERT INTO jc VALUES (1,'a'),(2,'b')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, st + 0, st = 2, st > 1, st = 'paid' FROM e WHERE id < 5 ORDER BY id", "1 2 1 1 1|2 1 0 0 0|3 3 0 1 0|4 <nil> <nil> <nil> <nil>"},
		{"SELECT id FROM e WHERE st = 2 ORDER BY id", "1|5"},
		{"SELECT id FROM e WHERE st IN (1, 3) ORDER BY id", "2|3"},
		{"SELECT st FROM e WHERE id = 5", "paid"},
		{"SELECT id FROM e WHERE b = c ORDER BY id", "2|5"},
		{"SELECT id FROM e WHERE c = b ORDER BY id", "2|5"},
		{"SELECT jb.id, jc.id FROM jb JOIN jc ON jb.b = jc.c ORDER BY 1, 2", "2 1"},
		{"SELECT COUNT(*) FROM jb, jc WHERE jb.b = jc.c", "1"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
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
				if b, ok := v.(bool); ok {
					v = 0
					if b {
						v = 1
					}
				}
				parts[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(parts, " "))
		}
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
