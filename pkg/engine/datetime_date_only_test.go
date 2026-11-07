package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// A date written to a DATETIME column was stored as given ('2024-01-31',
// '2024-2-1 5:6:7'), where MySQL stores '2024-01-31 00:00:00'; and a
// DATETIME compared with a date (d = '2024-01-31', d <= '2024-01-31',
// DATETIME = DATE joins) compared the strings, so midnight rows matched
// only in the form they were written. Writes now normalize, comparisons
// pad a date to midnight against a date-time, and index lookups, ranges
// and hash-join keys follow. Results are MySQL 8.4's.
func TestDatetimeDateOnlyValues(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE ev (id INT PRIMARY KEY, d DATETIME, d3 DATETIME(3), dd DATE, KEY ev_d (d))",
		"INSERT INTO ev VALUES (1, '2024-01-31', '2024-01-31', '2024-01-31'), (2, '2024-01-31 10:00:00', '2024-01-31 10:00:00.5', '2024-02-01'), (3, '2024-2-1 5:6:7', '2024-02-01', '2024-02-01')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, d, d3, dd FROM ev ORDER BY id", "1 2024-01-31 00:00:00 2024-01-31 00:00:00.000 2024-01-31|2 2024-01-31 10:00:00 2024-01-31 10:00:00.500 2024-02-01|3 2024-02-01 05:06:07 2024-02-01 00:00:00.000 2024-02-01"},
		{"SELECT id FROM ev WHERE d = '2024-01-31' ORDER BY id", "1"},
		{"SELECT id FROM ev WHERE d = '2024-01-31 00:00:00' ORDER BY id", "1"},
		{"SELECT id FROM ev WHERE d3 = '2024-01-31' ORDER BY id", "1"},
		{"SELECT id FROM ev WHERE d <= '2024-01-31' ORDER BY id", "1"},
		{"SELECT id FROM ev WHERE d BETWEEN '2024-01-31' AND '2024-02-01' ORDER BY id", "1|2"},
		{"SELECT id FROM ev WHERE d > '2024-01-31' ORDER BY id", "2|3"},
		{"SELECT id FROM ev WHERE dd = '2024-02-01 00:00:00' ORDER BY id", "2|3"},
		{"SELECT id FROM ev WHERE d IN ('2024-01-31', '2024-02-01 05:06:07') ORDER BY id", "1|3"},
		{"SELECT COUNT(*) FROM ev a JOIN ev b ON a.d = b.dd", "1"},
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
