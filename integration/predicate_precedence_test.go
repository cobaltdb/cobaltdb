package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// IN, BETWEEN, LIKE and REGEXP bind tighter than comparisons in MySQL:
// a = b IN (0) is a = (b IN (0)). The parser read (a = b) IN (0), so
// such conditions selected other rows. A hex or bit literal used as a
// condition (CASE WHEN 0x41, NOT b'1', 0x41 AND 1) is its number, not its
// text. Expected values are MySQL 8.4's.
func TestPredicatePrecedenceAndHexConditions(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE pt (id INT PRIMARY KEY, a INT, s VARCHAR(5))",
		"INSERT INTO pt VALUES (1, 1, 'a'), (2, 0, 'b'), (3, NULL, 'c')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT 1 = 2 IN (0), 1 = 2 NOT IN (0), 'abc' >= 'b' IN (0), 2 IN (2) = 1":                        "0 1 0 1",
		"SELECT id FROM pt WHERE a = s IN ('a') ORDER BY id":                                              "1|2",
		"SELECT id FROM pt WHERE a = 1 AND s LIKE 'a' OR a = 0 BETWEEN 0 AND 0 ORDER BY id":               "1",
		"SELECT id FROM pt WHERE a NOT IN (0) = 1 ORDER BY id":                                            "1",
		"SELECT CASE WHEN 0x41 THEN 'y' ELSE 'n' END, NOT 0x41, 0x41 AND 1, IF(0x00, 'y', 'n'), NOT b'1'": "y 0 1 n 0",
		"SELECT 0x41 XOR 0, 0x41 OR 0, CASE WHEN b'0' THEN 1 ELSE 2 END":                                  "1 1 2",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		cols := rows.Columns()
		var got []string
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
				if b, ok := v.(bool); ok {
					v = map[bool]int{true: 1, false: 0}[b]
				}
				parts = append(parts, fmt.Sprint(v))
			}
			got = append(got, strings.Join(parts, " "))
		}
		rows.Close()
		if strings.Join(got, "|") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, "|"), want)
		}
	}
}
