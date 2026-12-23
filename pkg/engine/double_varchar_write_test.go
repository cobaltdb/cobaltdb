package engine

import (
	"context"
	"strings"
	"testing"
)

// A DOUBLE written to a CHAR/VARCHAR(n) column is MySQL's my_gcvt text in
// n characters, also in strict mode: 3221225470.5 into VARCHAR(8) is
// '3.2212e9' (it was 1406), 1.0000001 is '1' (it was cut to '1.000000').
func TestDoubleIntoShortVarchar(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, i INT, f DOUBLE)",
		"INSERT INTO s VALUES (1, 2147483647, 1e-7), (2, 100, 1e20)",
		"CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, c VARCHAR(8), w VARCHAR(255))",
		"INSERT INTO t (c, w) SELECT i * 1.5e0, f FROM s ORDER BY id",
		"INSERT INTO t (c, w) SELECT f + 1, 1e-5 FROM s ORDER BY id",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT c, w FROM t ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var c, w string
		if err := rows.Scan(&c, &w); err != nil {
			t.Fatal(err)
		}
		got = append(got, c+"/"+w)
	}
	want := "3.2212e9/0.0000001 150/1e20 1/0.00001 1e20/0.00001"
	if g := strings.Join(got, " "); g != want {
		t.Errorf("got %s\nwant %s", g, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE n (c VARCHAR(2))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO n VALUES (-1e300 * 10)"); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("-1e301 into VARCHAR(2): %v, want too long", err)
	}
}
