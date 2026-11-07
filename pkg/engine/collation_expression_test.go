package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// String functions keep their argument's collation in MySQL, so LEFT(s,
// 3), UPPER(s) and CONCAT(s, ”) over a case-insensitive column group,
// compare and sort case-insensitively. CobaltDB only knew a column's or an
// explicit COLLATE's collation: GROUP BY LEFT(s, 3) kept 'App', 'app' and
// 'APP' apart, and DISTINCT of such an expression, ORDER BY of joined
// results and ORDER BY of grouped results sorted byte-wise. A _bin column
// stays byte-wise. Results are MySQL 8.4's.
func TestCollationThroughExpressions(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE f (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, b VARCHAR(20) COLLATE utf8mb4_bin)",
		"CREATE TABLE g (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO f VALUES (1,'Apple','Apple'),(2,'apple','apple'),(3,'APPLE pie','APPLE pie'),(4,'Berry','Berry'),(5,'berry','berry'),(6,'cherry','cherry')",
		"INSERT INTO g VALUES (1,'APPLE'),(2,'BERRY'),(3,'kiwi')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT LEFT(s, 3) p, COUNT(*) FROM f GROUP BY p ORDER BY p", "App 3|Ber 2|che 1"},
		{"SELECT UPPER(s) u, COUNT(*) FROM f GROUP BY u ORDER BY u", "APPLE 2|APPLE PIE 1|BERRY 2|CHERRY 1"},
		{"SELECT s, COUNT(*) FROM f GROUP BY s ORDER BY s", "Apple 2|APPLE pie 1|Berry 2|cherry 1"},
		{"SELECT COUNT(DISTINCT LEFT(s, 3)), COUNT(DISTINCT LEFT(b, 3)) FROM f", "3 6"},
		{"SELECT COUNT(*) FROM (SELECT DISTINCT LEFT(s, 2) FROM f) t", "3"},
		{"SELECT f.s, g.s FROM f JOIN g ON g.id = f.id ORDER BY f.s", "Apple APPLE|apple BERRY|APPLE pie kiwi"},
		{"SELECT id FROM f WHERE UPPER(s) = 'apple' ORDER BY id", "1|2"},
		{"SELECT id FROM f WHERE CONCAT(b, '') = 'apple' ORDER BY id", "2"},
		{"SELECT LEFT(b, 3) p, COUNT(*) FROM f GROUP BY p ORDER BY p", "APP 1|App 1|Ber 1|app 1|ber 1|che 1"},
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

// ORDER BY over a derived result (a derived table, information_schema)
// sorted byte-wise even when the column is case-insensitive: 'B2' before
// 'a2', and PRIMARY before every lower-case index name, which MySQL's
// case-insensitive information_schema columns sort among them.
func TestDerivedOrderByFolds(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE f (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, UNIQUE KEY m_s (s), KEY a_id_s (id, s))",
		"INSERT INTO f VALUES (1,'b'),(2,'A'),(3,'a2'),(4,'B2')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT s FROM (SELECT s FROM f) t ORDER BY s", "A|a2|b|B2"},
		{"SELECT DISTINCT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'f' ORDER BY INDEX_NAME", "a_id_s|m_s|PRIMARY"},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		var out []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprint(v))
		}
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}

// GROUP BY LOWER(s) ORDER BY 1 sorted its groups byte-wise: the ORDER BY
// item names a hidden column of the grouped result, which the folding
// marks missed, so the 'ç' group came after 'd'. MySQL 8.4's order.
func TestGroupedPositionalOrderByFolds(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE u (id INT PRIMARY KEY, s VARCHAR(30) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO u VALUES (1,'ç'),(2,'b'),(3,'C'),(4,'a'),(5,'d')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT LOWER(s), COUNT(*) FROM u GROUP BY LOWER(s) ORDER BY 1")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		var s, n interface{}
		if err := rows.Scan(&s, &n); err != nil {
			t.Fatal(err)
		}
		out = append(out, fmt.Sprint(s, " ", n))
	}
	rows.Close()
	if got, want := strings.Join(out, "|"), "a 1|b 1|ç 2|d 1"; got != want {
		t.Errorf("groups\n got %s\nwant %s", got, want)
	}
}

// MIN and MAX of a case-insensitive argument compare under its collation
// in MySQL: MAX over 'apple' and 'Banana' is 'Banana' and MIN over
// 'apple' and 'äpfel' is 'äpfel'; byte-wise CobaltDB returned 'apple'.
// Single-table (fast path), grouped, joined and derived aggregates;
// a _bin column stays byte-wise. Results are MySQL 8.4's.
func TestMinMaxFoldCaseInsensitive(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE f (id INT PRIMARY KEY, g INT, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, b VARCHAR(20) COLLATE utf8mb4_bin)",
		"INSERT INTO f VALUES (1,1,'apple','apple'),(2,1,'Banana','Banana'),(3,2,'cherry','cherry'),(4,2,'Apricot','Apricot'),(5,2,'äpfel','äpfel')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT MIN(s), MAX(s), MIN(b), MAX(b) FROM f", "äpfel cherry Apricot äpfel"},
		{"SELECT g, MIN(s), MAX(s) FROM f GROUP BY g ORDER BY g", "1 apple Banana|2 äpfel cherry"},
		{"SELECT MAX(UPPER(s)), MIN(LOWER(s)) FROM f", "CHERRY äpfel"},
		{"SELECT f2.g, MAX(f.s) FROM f JOIN f f2 ON f2.id = f.id GROUP BY f2.g ORDER BY f2.g", "1 Banana|2 cherry"},
		{"SELECT MAX(t.s), MIN(t.s) FROM (SELECT s FROM f) t", "cherry äpfel"},
		{"SELECT MAX(s) FROM f WHERE g = 1", "Banana"},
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
