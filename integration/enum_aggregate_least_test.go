package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// SUM/AVG of an ENUM column read each value as its position and of a SET
// column as its bit mask, as in MySQL; they summed the text (0). GREATEST
// and LEAST of strings compare under the collation, so LEAST('a', 'B') is
// 'a' with a case-insensitive default; it compared bytes ('B').
func TestEnumAggregatesAndCollatedLeast(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.DefaultCollation = "utf8mb4_0900_ai_ci"
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE e (id INT PRIMARY KEY, g INT, c ENUM('a','b','c'), s SET('x','y','z'), n VARCHAR(5))",
		"INSERT INTO e VALUES (1,1,'a','x,z','A'),(2,1,'c','y','b'),(3,2,'b','x','C'),(4,2,NULL,'','d')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT SUM(c), AVG(c), SUM(s), MAX(c) FROM e":                                    "6 2 8 c",
		"SELECT g, SUM(c) FROM e GROUP BY g ORDER BY SUM(c) DESC":                         "1 4|2 2",
		"SELECT id, SUM(c) OVER (ORDER BY id) FROM e ORDER BY id":                         "1 1|2 4|3 6|4 6",
		"SELECT t.g, SUM(t.c) FROM e t JOIN e u ON u.id = t.id GROUP BY t.g ORDER BY t.g": "1 4|2 2",
		"SELECT g FROM e GROUP BY g HAVING SUM(c) > 3":                                    "1",
		"SELECT LEAST('a', 'B'), GREATEST('a', 'B'), LEAST(n, 'b') FROM e ORDER BY id":    "a B A|a B b|a B b|a B b",
		"SELECT GREATEST('abc', 'ABD'), LEAST(BINARY 'a', 'B'), GREATEST(1, 2.5)":         "ABD B 2.5",
		"SELECT GREATEST('abc', 'ABC'), LEAST('ABC', 'abc'), GREATEST('A', 'b', 'B')":     "ABC ABC B",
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
