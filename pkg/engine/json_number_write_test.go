package engine

import (
	"context"
	"strings"
	"testing"
)

// A number written to a JSON column over the MySQL protocol is MySQL's
// 3140 ("not a JSON text, may need CAST") when its expression is numeric:
// literals, numeric columns, arithmetic, numeric functions, TRUE. Strings,
// CAST(n AS JSON), JSON extractions and JSON functions are JSON values,
// also through INSERT ... SELECT, and embedded sessions store numbers.
func TestJSONColumnRefusesNumbers(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	for _, q := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, i INT, jj JSON)",
		`INSERT INTO s VALUES (1, 5, '{"a": 1, "b": [2]}')`,
		"CREATE TABLE j (id INT AUTO_INCREMENT PRIMARY KEY, c JSON)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		"INSERT INTO j (c) VALUES (1)",
		"INSERT INTO j (c) VALUES (1 + 1)",
		"INSERT INTO j (c) VALUES (TRUE)",
		"INSERT INTO j (c) SELECT i FROM s",
		"INSERT INTO j (c) SELECT SUM(i) FROM s",
		"INSERT INTO j (c) SELECT JSON_LENGTH(jj) FROM s",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "may need CAST") {
			t.Errorf("%s: %v, want 3140", q, err)
		}
	}
	for _, q := range []string{
		"INSERT INTO j (c) VALUES ('1')",
		"INSERT INTO j (c) VALUES (CAST(7 AS JSON))",
		"INSERT INTO j (c) SELECT CAST(i AS JSON) FROM s",
		"INSERT INTO j (c) SELECT jj->'$.a' FROM s",
		"INSERT INTO j (c) SELECT JSON_EXTRACT(jj, '$.b[0]') FROM s",
		"INSERT INTO j (c) SELECT IF(1, CAST(3 AS JSON), NULL) FROM s",
		"INSERT INTO j (c) SELECT JSON_ARRAY(i) FROM s",
		"INSERT INTO j (c) SELECT jj FROM s",
		"UPDATE j SET c = CAST(9 AS JSON) WHERE id = 1",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
	for _, q := range []string{"UPDATE j SET c = 5", "UPDATE j JOIN s ON s.id = j.id SET j.c = s.i"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "may need CAST") {
			t.Errorf("%s: %v, want 3140", q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT COUNT(*) FROM j")
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for rows.Next() {
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
	}
	rows.Close()
	if n != 8 {
		t.Errorf("JSON rows = %d, want 8", n)
	}
	// Embedded sessions keep storing numbers.
	if _, err := db.Exec(context.Background(), "INSERT INTO j (c) VALUES (1)"); err != nil {
		t.Errorf("embedded INSERT of 1: %v", err)
	}
}
