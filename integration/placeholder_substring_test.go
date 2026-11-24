package integration

import "testing"

// SUBSTRING/MID/TRIM with placeholders after another placeholder: the
// parser's look-ahead for SUBSTRING(x FROM y) numbered the ?s twice, so
// the query failed with "placeholder index out of range" (ORMs bind
// SUBSTRING(?, ?, ?) for paging text).
func TestPlaceholdersInSubstringAndTrim(t *testing.T) {
	db, ctx := p2db(t)
	rows, err := db.Query(ctx, "SELECT LEFT(?, 2), SUBSTRING(?, ?, ?), MID(?, 1, ?), TRIM(?), ?", "abcdef", "hello", 2, 3, "xyz", 2, "  t  ", 7)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no row")
	}
	var a, b, c, d string
	var e int64
	if err := rows.Scan(&a, &b, &c, &d, &e); err != nil {
		t.Fatal(err)
	}
	if a != "ab" || b != "ell" || c != "xy" || d != "t" || e != 7 {
		t.Fatalf("got %q %q %q %q %d", a, b, c, d, e)
	}
}
