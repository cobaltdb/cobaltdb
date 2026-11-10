package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An AUTO_INCREMENT column that is not the primary key is numbered as in
// MySQL. SuiteCRM's cases table has a char(36) id primary key and
// `case_number int NOT NULL AUTO_INCREMENT` with a UNIQUE key: every row
// stored 0, so the second case failed with a duplicate key on casesnumk.
func TestNonKeyAutoIncrementColumn(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			dsn := path
			if path == "disk" {
				dsn = t.TempDir() + "/ai.db"
			}
			db, err := engine.Open(dsn, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			for _, sql := range []string{
				"CREATE TABLE cases (`id` char(36) NOT NULL, `name` varchar(255) NULL, `case_number` int(11) NOT NULL auto_increment, PRIMARY KEY (id), UNIQUE casesnumk (case_number), KEY case_number (case_number))",
				"INSERT INTO cases (id, name) VALUES ('a', 'x')",
				"INSERT INTO cases (id, name) VALUES ('b', 'y'), ('c', 'z')",
				"INSERT INTO cases VALUES ('d', 'null', NULL)",
				"INSERT INTO cases VALUES ('e', 'zero', 0)",
				"INSERT INTO cases VALUES ('f', 'ten', 10)",
				"INSERT INTO cases (id, name) VALUES ('g', 'next')",
				"CREATE TABLE p (id int PRIMARY KEY, n int NOT NULL AUTO_INCREMENT, KEY (n))",
				"INSERT INTO p (id) VALUES (100), (200)",
				"INSERT INTO p (id) VALUES (5)",
			} {
				if _, err := db.Exec(ctx, sql); err != nil {
					t.Fatalf("%s: %v", sql, err)
				}
			}
			tx, err := db.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, "INSERT INTO cases (id, name) VALUES ('h', 'tx')"); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if got, want := rowsToStr(t, db, ctx, "SELECT id, case_number FROM cases ORDER BY id"),
				"a|1;b|2;c|3;d|4;e|5;f|10;g|11;h|12"; got != want {
				t.Errorf("cases = %q, want %q", got, want)
			}
			// Primary key values do not raise the other column's counter.
			if got, want := rowsToStr(t, db, ctx, "SELECT id, n FROM p ORDER BY id"), "5|3;100|1;200|2"; got != want {
				t.Errorf("p = %q, want %q", got, want)
			}
		})
	}
}
