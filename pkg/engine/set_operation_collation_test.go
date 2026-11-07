package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// UNION, INTERSECT and EXCEPT compared rows byte-wise, so over
// case-insensitive columns 'Apple' and 'APPLE' were two rows and their
// ORDER BY sorted upper case first. MySQL compares them under the columns'
// collation (keeping the first row met) and sorts folded. Both the
// top-level path (DB.executeUnion) and derived tables / CTEs
// (executeCTEUnion) are checked. Results are MySQL 8.4's.
func TestSetOperationsCompareUnderCollation(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE a (id INT PRIMARY KEY, s VARCHAR(10)) COLLATE utf8mb4_0900_ai_ci",
		"CREATE TABLE b (id INT PRIMARY KEY, s VARCHAR(10)) COLLATE utf8mb4_0900_ai_ci",
		"CREATE TABLE c (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_bin)",
		"INSERT INTO a VALUES (1,'Apple'),(2,'pear'),(3,'Kiwi'),(4,'apple')",
		"INSERT INTO b VALUES (1,'APPLE'),(2,'Plum'),(3,'kiwi')",
		"INSERT INTO c VALUES (1,'APPLE'),(2,'apple')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT COUNT(*) FROM (SELECT s FROM a UNION SELECT s FROM b) x", "4"},
		{"SELECT COUNT(*) FROM (SELECT s FROM a INTERSECT SELECT s FROM b) x", "2"},
		{"SELECT COUNT(*) FROM (SELECT s FROM a EXCEPT SELECT s FROM b) x", "1"},
		{"WITH u AS (SELECT s FROM a UNION SELECT s FROM b) SELECT COUNT(*) FROM u", "4"},
		{"SELECT COUNT(*) FROM (SELECT s, id FROM a UNION SELECT s, id FROM b) x", "5"},
		{"SELECT COUNT(*) FROM (SELECT s FROM c UNION SELECT s FROM c) x", "2"},
		{"SELECT s FROM a EXCEPT SELECT s FROM b ORDER BY s", "pear"},
		{"SELECT s FROM a INTERSECT SELECT s FROM b ORDER BY s", "Apple|Kiwi"},
		{"SELECT s FROM a UNION ALL SELECT s FROM b ORDER BY s, 1", "Apple|apple|APPLE|Kiwi|kiwi|pear|Plum"},
		{"SELECT LOWER(s) FROM a UNION SELECT UPPER(s) FROM b ORDER BY 1", "apple|kiwi|pear|PLUM"},
		{"SELECT x.s FROM (SELECT s FROM a UNION ALL SELECT s FROM b ORDER BY s LIMIT 3) x", "Apple|apple|APPLE"},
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
