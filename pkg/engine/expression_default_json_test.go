package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// MySQL 8 allows expression defaults, and JSON columns can only have one
// (DEFAULT (JSON_ARRAY()), DEFAULT (JSON_OBJECT())). Defaults were
// evaluated by a context-free evaluator without the string and JSON
// functions, so every INSERT that relied on such a default failed with
// "unsupported function in value expression: JSON_ARRAY". Results are
// MySQL 8.4's.
func TestExpressionDefaultsUseEveryFunction(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY AUTO_INCREMENT, email VARCHAR(50), created DATETIME DEFAULT (NOW()), uid VARCHAR(36) DEFAULT (UUID()), score INT DEFAULT (10 * 2), tags JSON DEFAULT (JSON_ARRAY()), meta JSON DEFAULT (JSON_OBJECT('v', 1)), code VARCHAR(10) DEFAULT (UPPER(CONCAT('ab', 'c'))))",
		"INSERT INTO u (email) VALUES ('A@x.com'), ('b@x.com')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT id, created IS NOT NULL, LENGTH(uid), score, tags, meta, code FROM u ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		vals := make([]interface{}, 7)
		ptrs := make([]interface{}, 7)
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
			parts[i] = strings.ReplaceAll(fmt.Sprint(v), " ", "")
		}
		out = append(out, strings.Join(parts, " "))
	}
	if got, want := strings.Join(out, "|"), `1 1 36 20 [] {"v":1} ABC|2 1 36 20 [] {"v":1} ABC`; got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	if _, err := db.Exec(ctx, "UPDATE nope SET a = 1"); err == nil || !strings.Contains(err.Error(), "table 'nope' not found") {
		t.Errorf("UPDATE of a missing table: %v, want the table named", err)
	}
	if _, err := db.Exec(ctx, "DROP INDEX nope ON u"); err == nil || !strings.Contains(err.Error(), "index 'nope' not found") {
		t.Errorf("DROP INDEX of a missing index: %v, want the index named", err)
	}
}
