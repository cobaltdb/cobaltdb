package engine

import (
	"context"
	"strings"
	"testing"
)

// An aggregate of a DECIMAL column used in a string context lost its
// scale: CONCAT(MAX(price)) was '10' and CAST(MIN(p) AS CHAR) '2.5' where
// MySQL writes '10.00' and '2.50' (AVG adds four digits). Row-level ABS,
// -x, ROUND/TRUNCATE(x, n) and IFNULL/COALESCE keep the scale too.
func TestAggregateDecimalText(t *testing.T) {
	db, err := Open(":memory:", DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE da (id INT PRIMARY KEY, g INT, p DECIMAL(10,2), q DECIMAL(8,3))",
		"INSERT INTO da VALUES (1,1,2.5,1.125),(2,1,10,NULL),(3,2,0.1,7)",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	check := func(q, want string) {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var s string
			if err := rows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		if got := strings.Join(out, ";"); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	check("SELECT CONCAT(MAX(p), '|', MIN(q), '|', SUM(p), '|', AVG(p)) FROM da", "10.00|1.125|12.60|4.200000")
	check("SELECT CONCAT(g, ':', SUM(p), ':', LENGTH(MAX(q))) FROM da GROUP BY g ORDER BY g", "1:12.50:5;2:0.10:5")
	check("SELECT CONCAT(ROUND(p, 1), '/', ABS(-p), '/', IFNULL(q, p), '/', COALESCE(q, 0)) FROM da ORDER BY id",
		"2.5/2.50/1.125/1.125;10.0/10.00/10.000/0.000;0.1/0.10/7.000/7.000")
	check("SELECT CONCAT(MAX(p) * 2) FROM da", "20.00")
}
