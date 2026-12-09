package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestSetOpDatesCompareAsDatetime checks set operations over a DATE and
// a DATETIME or TIMESTAMP column against MySQL 8.4's results: the column
// is a DATETIME, and its DATE values read with a midnight time before
// rows are compared, so '2024-01-05' and '2024-01-05 00:00:00' are one
// row. Top-level, derived and CTE forms; derived ones streamed, spilled
// and held.
func TestSetOpDatesCompareAsDatetime(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "w.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, s := range []string{
		"CREATE TABLE dd (id INT PRIMARY KEY, d DATE, dt DATETIME, d3 DATETIME(3), ts TIMESTAMP NULL, v VARCHAR(20))",
		"INSERT INTO dd VALUES (1, '2024-01-05', '2024-01-05 00:00:00', '2024-01-05 00:00:00.000', '2024-01-05 00:00:00', '2024-01-05')," +
			"(2, '2024-01-06', '2024-01-07 10:00:00', '2024-01-06 00:00:00.500', NULL, 'x')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	// MySQL 8.4's results.
	cases := []struct{ q, want string }{
		{"SELECT d FROM dd UNION SELECT dt FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00|2024-01-07 10:00:00"},
		{"SELECT d FROM dd UNION SELECT d3 FROM dd", "2024-01-05 00:00:00.000|2024-01-06 00:00:00.000|2024-01-06 00:00:00.500"},
		{"SELECT d FROM dd UNION SELECT ts FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00|<nil>"},
		{"SELECT d FROM dd UNION SELECT CAST(d AS DATETIME) FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00"},
		{"SELECT d FROM dd UNION SELECT NULL FROM dd UNION SELECT dt FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00|<nil>|2024-01-07 10:00:00"},
		{"SELECT d FROM dd INTERSECT SELECT dt FROM dd", "2024-01-05 00:00:00"},
		{"SELECT d FROM dd EXCEPT SELECT dt FROM dd", "2024-01-06 00:00:00"},
		{"SELECT dt FROM dd INTERSECT ALL SELECT d FROM dd", "2024-01-05 00:00:00"},
		// Temporal expressions count with their static type.
		{"SELECT d FROM dd UNION SELECT d + INTERVAL 0 SECOND FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00"},
		{"SELECT d FROM dd UNION SELECT DATE_ADD(d, INTERVAL 0 DAY) + INTERVAL 0 SECOND FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00"},
		{"SELECT d FROM dd INTERSECT SELECT TIMESTAMP(d) FROM dd", "2024-01-05 00:00:00|2024-01-06 00:00:00"},
		{"SELECT d + INTERVAL 1 HOUR FROM dd UNION SELECT d FROM dd", "2024-01-05 01:00:00|2024-01-06 01:00:00|2024-01-05 00:00:00|2024-01-06 00:00:00"},
		// DATE expressions keep the column a DATE.
		{"SELECT d FROM dd UNION SELECT d + INTERVAL 1 DAY FROM dd", "2024-01-05|2024-01-06|2024-01-07"},
		{"SELECT DATE(dt) FROM dd UNION SELECT d FROM dd", "2024-01-05|2024-01-07|2024-01-06"},
		// A VARCHAR column stays text: no widening.
		{"SELECT d FROM dd UNION SELECT v FROM dd", "2024-01-05|2024-01-06|x"},
	}
	show := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for _, r := range rows.rows {
			out = append(out, fmt.Sprint(r[0]))
		}
		return strings.Join(out, "|")
	}
	check := func(mode string) {
		t.Helper()
		for _, c := range cases {
			for _, q := range []string{c.q, "SELECT * FROM (" + c.q + ") x", "WITH c AS (" + c.q + ") SELECT * FROM c"} {
				if got := show(q); got != c.want {
					t.Errorf("%s: %s: got %q, want %q", mode, q, got, c.want)
				}
			}
		}
		// The DATE value counts as the midnight date-time in an outer WHERE.
		if got := show("SELECT COUNT(*) FROM (SELECT d FROM dd UNION ALL SELECT dt FROM dd) x WHERE d = '2024-01-05 00:00:00'"); got != "2" {
			t.Errorf("%s: outer WHERE over the widened column: %s rows, want 2", mode, got)
		}
	}
	check("streamed")
	restore := catalog.SetUnionSpillBytes(1)
	check("spilled")
	restore()
	restore = catalog.SetUnionStreaming(false)
	check("held")
	restore()
}
