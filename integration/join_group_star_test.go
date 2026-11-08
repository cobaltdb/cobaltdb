package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// SELECT t.* (or *) of a JOIN with GROUP BY returned NULL for the first
// column, and a column after t.* took the value of the select item that
// followed the star: the grouped join path paired the expanded select
// columns with stmt.Columns by position. WordPress lists posts of a
// category with SELECT wp_posts.* ... LEFT JOIN wp_term_relationships ...
// GROUP BY wp_posts.ID, so every post came back with ID NULL (wp post list
// --category_name showed 0). Expected values are MySQL 8.4's.
func TestJoinGroupByStarColumns(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE p (ID BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, title TEXT, d DATETIME)",
		"CREATE TABLE r (object_id BIGINT UNSIGNED NOT NULL, tt BIGINT UNSIGNED NOT NULL, PRIMARY KEY (object_id, tt))",
		"INSERT INTO p (title, d) VALUES ('a', '2024-01-01'), ('b', '2024-01-02')",
		"INSERT INTO r VALUES (1, 2), (2, 2), (2, 3)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT p.* FROM p LEFT JOIN r ON (p.ID = r.object_id) WHERE r.tt IN (2) GROUP BY p.ID ORDER BY p.d DESC":         "2 b 2024-01-02 00:00:00|1 a 2024-01-01 00:00:00",
		"SELECT p.*, COUNT(*) FROM p JOIN r ON p.ID = r.object_id GROUP BY p.ID ORDER BY p.ID":                            "1 a 2024-01-01 00:00:00 1|2 b 2024-01-02 00:00:00 2",
		"SELECT r.*, p.title FROM p JOIN r ON p.ID = r.object_id GROUP BY r.object_id, r.tt ORDER BY 1, 2":                "1 2 a|2 2 b|2 3 b",
		"SELECT p.title AS name, r.tt AS z, p.* FROM p JOIN r ON p.ID = r.object_id GROUP BY p.ID, r.tt ORDER BY p.ID, z": "a 2 1 a 2024-01-01 00:00:00|b 2 2 b 2024-01-02 00:00:00|b 3 2 b 2024-01-02 00:00:00",
		"SELECT CONCAT(p.title, '-', COUNT(*)) x, p.* FROM p JOIN r ON p.ID = r.object_id GROUP BY p.ID ORDER BY x":       "a-1 1 a 2024-01-01 00:00:00|b-2 2 b 2024-01-02 00:00:00",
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
