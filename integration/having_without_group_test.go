package integration

import "testing"

// HAVING in a query without GROUP BY or aggregates filters the result rows
// in MySQL; the engine read HAVING only on its grouped paths, so these
// queries returned every row. Expected results are MySQL 8.4's.
func TestHavingWithoutGroupingFiltersRows(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, q := range []string{
		"CREATE TABLE h (id INT PRIMARY KEY, s VARCHAR(10))",
		"INSERT INTO h VALUES (1,'ab'),(2,'abc'),(3,'x')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT s, CHAR_LENGTH(s) l FROM h HAVING l > 2 ORDER BY s", "abc|3"},
		{"SELECT s, id l FROM h HAVING l > 2", "x|3"},
		{"SELECT s FROM h HAVING CHAR_LENGTH(s) > 2", "abc"},
		{"SELECT s, id FROM h WHERE id > 1 HAVING s <> 'x'", "abc|2"},
		{"SELECT 1 AS a HAVING a > 2", ""},
		{"SELECT 3 AS a HAVING a > 2", "3"},
		{"SELECT h1.s, h2.id x FROM h h1 JOIN h h2 ON h2.id = h1.id HAVING x >= 2 ORDER BY h1.s", "abc|2;x|3"},
		{"SELECT d.s FROM (SELECT s, id FROM h) d HAVING d.s LIKE 'a%' ORDER BY d.s", "ab;abc"},
		{"SELECT s, ROW_NUMBER() OVER (ORDER BY id) rn FROM h HAVING s <> 'x' ORDER BY id", "ab|1;abc|2"},
		// Grouped and aggregate queries keep their HAVING.
		{"SELECT COUNT(*) c FROM h HAVING c > 5", ""},
		{"SELECT s FROM h GROUP BY s HAVING s > 'ab' ORDER BY s", "abc;x"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.q, got, tc.want)
		}
	}
}
