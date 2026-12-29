package engine

import (
	"context"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// SUM/AVG(DISTINCT x) of a DECIMAL x add x's values at x's scale, as
// MySQL's Aggregator_distinct keeps them in a field of x's type: 0.1/b
// has scale 5, so 0.1/949.9 counts as 0.00011, and the two quotients
// equal at that scale count once. MySQL 8.4's answers.
func TestDistinctDecimalArgumentsAtTheirScale(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		"CREATE TABLE dz (id INT PRIMARY KEY, g INT, b DECIMAL(20,6), d DOUBLE)",
		"INSERT INTO dz VALUES (1,1,949.9,949.9),(2,1,33.505244,33.505244),(3,2,3,3),(4,2,3.000001,3.000001),(5,2,7,7),(6,3,NULL,NULL)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct{ q, want string }{
		{"SELECT AVG(DISTINCT 0.1/b), SUM(DISTINCT 0.1/b) FROM dz", "0.0126775 0.05071"},
		{"SELECT g, AVG(DISTINCT 1/b) FROM dz GROUP BY g ORDER BY g", "1 0.01545|2 0.2381|3 <nil>"},
		{"SELECT SUM(DISTINCT x), AVG(DISTINCT x) FROM (SELECT 1/b AS x FROM dz) t", "0.5071 0.126775"},
		{"SELECT t.g, AVG(DISTINCT 1/t.b) FROM dz t JOIN dz u ON u.id = t.id GROUP BY t.g ORDER BY t.g", "1 0.01545|2 0.2381|3 <nil>"},
		// A DOUBLE argument keeps its digits.
		{"SELECT ROUND(SUM(DISTINCT 1/d), 9) FROM dz", "0.840422515"},
	}
	run := func(label string) {
		for _, c := range cases {
			rows, err := db.Query(ctx, c.q)
			if err != nil {
				t.Fatalf("%s %s: %v", label, c.q, err)
			}
			got := ""
			for rows.Next() {
				vals := make([]interface{}, len(rows.Columns()))
				ptrs := make([]interface{}, len(vals))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := rows.Scan(ptrs...); err != nil {
					t.Fatal(err)
				}
				if got != "" {
					got += "|"
				}
				for i, v := range vals {
					if i > 0 {
						got += " "
					}
					if f, ok := v.(float64); ok {
						got += fmt.Sprint(f)
					} else {
						got += fmt.Sprint(v)
					}
				}
			}
			rows.Close()
			if got != c.want {
				t.Errorf("%s %s = %s, want %s", label, c.q, got, c.want)
			}
		}
	}
	run("streamed")
	restore := catalog.SetGroupSpillBytes(1)
	run("spilled")
	restore()
	restore = catalog.SetGroupStreaming(false)
	run("full pass")
	restore()
}
