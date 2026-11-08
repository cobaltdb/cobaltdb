package integration

import (
	"context"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Negating a string gives a DOUBLE in MySQL (a string in a number context
// is one), so -'abc' is the negative zero MySQL prints as -0; CobaltDB gave
// the integer 0. A JSON column used as a whole WHERE is a JSON condition:
// true unless the number 0 (JSON false is true). Expected values are
// MySQL 8.4's.
func TestNegatedStringsAndJSONColumnWhere(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t1 (id INT PRIMARY KEY, s VARCHAR(10), j JSON)",
		`INSERT INTO t1 VALUES (1, 'abc', '{"k":1}'), (2, '3x', '0'), (3, '-2', 'false'), (4, NULL, NULL)`,
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	var neg interface{}
	if err := db.QueryRow(ctx, "SELECT -s FROM t1 WHERE id = 1").Scan(&neg); err != nil {
		t.Fatal(err)
	}
	if f, ok := neg.(float64); !ok || f != 0 || !math.Signbit(f) {
		t.Errorf("-'abc' = %#v, want float64 -0", neg)
	}
	for q, want := range map[string]string{
		"SELECT -s FROM t1 WHERE id IN (2, 3) ORDER BY id": "-3|2",
		"SELECT id FROM t1 WHERE j ORDER BY id":            "1|3",
		"SELECT id FROM t1 WHERE NOT j ORDER BY id":        "2",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		var got []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprint(v))
		}
		rows.Close()
		if strings.Join(got, "|") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, "|"), want)
		}
	}
}
