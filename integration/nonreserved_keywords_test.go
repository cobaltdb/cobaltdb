package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL reserves only some keywords; the others name tables, columns and
// aliases unquoted. Gitea has a table `action` and computes its heatmap
// with `... AS timestamp ... GROUP BY timestamp`, which failed with
// "expected IDENTIFIER, got timestamp"; columns named end, offset, view,
// begin or commit failed too. Typed literals (DATE '...', TIME '...',
// TIMESTAMP '...') did not parse. Expected values are MySQL 8.4's.
func TestNonReservedKeywordsAsNames(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE action (id INT PRIMARY KEY, user_id INT, created_unix BIGINT)",
		"INSERT INTO action VALUES (1, 1, 1700000000), (2, 1, 1700000100), (3, 1, 1700100000)",
		"CREATE TABLE ranges (id INT PRIMARY KEY, begin INT, end INT, offset INT, view TEXT, commit INT, status INT)",
		"INSERT INTO ranges (id, begin, end, offset, view, commit, status) VALUES (1, 1, 5, 0, 'v', 1, 2)",
		"UPDATE ranges SET end = end + 1, offset = 2 WHERE id = 1",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT UNIX_TIMESTAMP(DATE_FORMAT(FROM_UNIXTIME(created_unix), '%Y-%m-%d %H:00:00')) DIV 900 * 900 AS timestamp, " +
			"count(user_id) as contributions FROM action WHERE user_id = 1 GROUP BY timestamp ORDER BY timestamp": "1699999200 2|1700100000 1",
		"SELECT 1 AS date, 2 AS time, 3 AS year, 4 AS status, 5 AS action":                           "1 2 3 4 5",
		"SELECT begin, end, offset, view, commit, end - begin AS len FROM ranges WHERE end > begin":  "1 6 2 v 1 5",
		"SELECT r.end, r.offset FROM ranges AS r ORDER BY end LIMIT 1 OFFSET 0":                      "6 2",
		"SELECT CASE WHEN end > 3 THEN end ELSE begin END FROM ranges":                               "6",
		"SELECT DATE '2024-02-29' + INTERVAL 1 DAY, TIMESTAMP '2024-01-01 10:00:00.5', TIME '1:2:3'": "2024-03-01 2024-01-01 10:00:00.5 01:02:03",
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
