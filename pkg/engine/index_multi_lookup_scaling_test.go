package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

// multiLookupTime builds a table of rows rows with a non-unique index on g
// (40 rows per value) and times 100 rounds of IN, OR, BETWEEN and range
// queries on the primary key and the index, checking each result size.
func multiLookupTime(t *testing.T, rows int) time.Duration {
	t.Helper()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	exec := func(s string, args ...interface{}) {
		t.Helper()
		if _, err := db.Exec(ctx, s, args...); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	exec("CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER, v INTEGER DEFAULT 0)")
	exec("CREATE INDEX t_g ON t (g)")
	groups := rows / 40
	for i := 0; i < rows; i += 1000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO t (id, g) VALUES ")
		for j := i; j < i+1000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,%d)", j, j%groups)
		}
		exec(sb.String())
	}
	count := func(want int, q string, args ...interface{}) {
		t.Helper()
		r, err := db.Query(ctx, q, args...)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for r.Next() {
			n++
		}
		r.Close()
		if n != want {
			t.Fatalf("%s %v returned %d rows, want %d", q, args, n, want)
		}
	}
	round := func(i int) {
		t.Helper()
		id := (i * 37) % (rows - 10)
		g := (i * 7) % (groups - 1)
		count(3, "SELECT * FROM t WHERE id IN (?, ?, ?, -5)", id, id+5, id+9)
		count(80, "SELECT id FROM t WHERE g IN (?, ?)", g, g+1)
		count(80, "SELECT id FROM t WHERE g = ? OR g = ?", g, g+1)
		orWant := 41 // the row with that id, unless it is in group g
		if id%groups == g {
			orWant = 40
		}
		count(orWant, "SELECT id FROM t WHERE id = ? OR g = ?", id, g)
		count(10, "SELECT id FROM t WHERE id BETWEEN ? AND ?", id, id+9)
		count(0, "SELECT id FROM t WHERE id BETWEEN ? AND ?", id+9, id)
		count(10, "SELECT id FROM t WHERE id > ?", rows-11)
		count(10, "SELECT id FROM t WHERE ? <= id AND g >= 0", rows-10)
		from := (i * 13) % (rows - 500)
		count(500, "SELECT id FROM t WHERE id BETWEEN ? AND ?", from, from+499)
		var n int64
		if err := db.QueryRow(ctx, "SELECT COUNT(*) FROM t WHERE g IN (?, ?) AND id >= 0", g, g+1).Scan(&n); err != nil || n != 80 {
			t.Fatalf("COUNT(*) g IN (%d, %d) = %d, %v; want 80", g, g+1, n, err)
		}
		r, err := db.Exec(ctx, "UPDATE t SET v = v + 1 WHERE id IN (?, ?)", id, id+1)
		if err != nil || r.RowsAffected != 2 {
			t.Fatalf("UPDATE ... IN: %v, %v; want 2 rows", r, err)
		}
	}
	round(0) // the first lookup builds the index's sorted key set
	start := time.Now()
	for i := 1; i <= 100; i++ {
		round(i)
	}
	return time.Since(start)
}

// WHERE col IN (...), an OR of indexable equalities and a BETWEEN on an
// INTEGER key scanned the whole table even with an index or primary key on
// the column (200 ms per query at 200,000 rows, where col = ? took 30 µs);
// ORMs emit IN lists for every eager load. They are now served by one
// lookup per value, and pk > ? / pk >= ? / wide BETWEEN on an INTEGER
// primary key (keyset pagination) read the key range. 40x more rows must not make them anywhere near 40x
// slower.
func TestInOrBetweenUseIndexes(t *testing.T) {
	if testing.Short() {
		t.Skip("builds a 160,000-row table")
	}
	small := multiLookupTime(t, 4000)
	big := multiLookupTime(t, 160000)
	t.Logf("100 rounds: %v at 4,000 rows, %v at 160,000 rows", small, big)
	if big > 8*small+100*time.Millisecond {
		t.Errorf("IN/OR/BETWEEN took %v at 160,000 rows vs %v at 4,000; they scan the table", big, small)
	}
}

// Rows found through several lookups come back once each and in the order
// a table scan returns them, as before.
func TestInListLookupOrderAndDuplicates(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, g INTEGER)",
		"CREATE INDEX t_g ON t (g)",
		"INSERT INTO t VALUES (1, 5), (2, 6), (3, 5), (10, 7), (20, 6), (-7, 5), (-1, 8)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]string{
		"SELECT id FROM t WHERE id IN (20, 3, 1, 3, 99)":          "1,3,20",
		"SELECT id FROM t WHERE g IN (7, 6, 5, 6)":                "-7,1,2,3,10,20",
		"SELECT id FROM t WHERE g = 6 OR id = 2 OR id IN (10, 2)": "2,10,20",
		"SELECT id FROM t WHERE id IN (NULL, 3)":                  "3",
		"SELECT id FROM t WHERE id IN ('3', 2.0)":                 "2,3",
		"SELECT id FROM t WHERE id BETWEEN 2 AND 10 AND g <> 6":   "3,10",
		// Ranges: negative keys do not sort numerically, so only lower
		// bounds >= 0 read the key range.
		"SELECT id FROM t WHERE id > 10":                   "20",
		"SELECT id FROM t WHERE 10 < id":                   "20",
		"SELECT id FROM t WHERE id >= 10 AND g = 6":        "20",
		"SELECT id FROM t WHERE id > 2.5":                  "3,10,20",
		"SELECT id FROM t WHERE id > -5":                   "-1,1,2,3,10,20",
		"SELECT id FROM t WHERE id < 2":                    "-1,-7,1", // table (key) order
		"SELECT id FROM t WHERE id BETWEEN -8 AND 5000":    "-1,-7,1,2,3,10,20",
		"SELECT id FROM t WHERE id BETWEEN 3 AND 5000":     "3,10,20",
		"SELECT id FROM t WHERE id > 9223372036854775807":  "",
		"SELECT id FROM t WHERE id >= 9223372036854775807": "",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(q, err)
		}
		var got []string
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			got = append(got, fmt.Sprint(id))
		}
		rows.Close()
		if strings.Join(got, ",") != want {
			t.Errorf("%s = %s, want %s", q, strings.Join(got, ","), want)
		}
	}
}
