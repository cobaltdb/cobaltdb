package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// A join materializes its rows in memory and had no bound: a forgotten join
// condition (9 million rows took about 2 GB) grew until the process ran out
// of memory, well before the default 60 s query timeout. A join step now
// fails with catalog.ErrQueryTooLarge past ConnectionPool.MaxIntermediateRows.
func TestJoinIntermediateRowLimit(t *testing.T) {
	open := func(limit int64) *DB {
		t.Helper()
		db, err := Open(":memory:", &Options{ConnectionPool: ConnectionPool{MaxIntermediateRows: limit}})
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		for _, s := range []string{
			"CREATE TABLE a (id INTEGER PRIMARY KEY, g INTEGER)",
			"CREATE TABLE b (id INTEGER PRIMARY KEY, g INTEGER)",
		} {
			if _, err := db.Exec(ctx, s); err != nil {
				t.Fatal(err)
			}
		}
		for _, table := range []string{"a", "b"} {
			var sb strings.Builder
			sb.WriteString("INSERT INTO " + table + " VALUES ")
			for i := 0; i < 100; i++ {
				if i > 0 {
					sb.WriteString(",")
				}
				fmt.Fprintf(&sb, "(%d,%d)", i, i%10)
			}
			if _, err := db.Exec(ctx, sb.String()); err != nil {
				t.Fatal(err)
			}
		}
		return db
	}
	count := func(db *DB, q string) (int64, error) {
		rows, err := db.Query(context.Background(), q)
		if err != nil {
			return 0, err
		}
		defer rows.Close()
		var n int64
		for rows.Next() {
			if err := rows.Scan(&n); err != nil {
				return 0, err
			}
		}
		return n, nil
	}

	db := open(5000)
	defer db.Close()
	for _, q := range []string{
		"SELECT COUNT(*) FROM a, b",                                    // cross join: 10,000 rows
		"SELECT COUNT(*) FROM a JOIN b ON a.g = b.g",                   // hash join: 1,000 rows, then...
		"SELECT COUNT(*) FROM a JOIN b ON a.g = b.g JOIN b c ON 1 = 1", // ...100,000
		"SELECT a.g, COUNT(*) FROM a JOIN b ON a.id >= b.id GROUP BY a.g",
		"SELECT COUNT(*) FROM a LEFT JOIN b ON a.id <> b.id", // 9,900 rows
	} {
		n, err := count(db, q)
		under := q == "SELECT COUNT(*) FROM a JOIN b ON a.g = b.g"
		switch {
		case under && (err != nil || n != 1000):
			t.Errorf("%s = %d, %v; want 1000", q, n, err)
		case !under && !errors.Is(err, catalog.ErrQueryTooLarge):
			t.Errorf("%s = %d, %v; want ErrQueryTooLarge", q, n, err)
		}
	}

	unlimited := open(-1)
	defer unlimited.Close()
	if n, err := count(unlimited, "SELECT COUNT(*) FROM a JOIN b ON a.g = b.g JOIN b c ON 1 = 1"); err != nil || n != 100000 {
		t.Errorf("unlimited: %d, %v; want 100000", n, err)
	}
}
