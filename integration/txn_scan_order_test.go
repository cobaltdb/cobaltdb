package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Inside a transaction an unordered SELECT returned the rows the
// transaction inserted in map order (4,1,2,3), not in primary key order
// as InnoDB does. Applications rely on that order without ORDER BY:
// Redmine's default data loop over IssueStatus.all built its workflows in
// another order than on MySQL.
func TestTransactionScanKeyOrder(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = t.TempDir() + "/o.db"
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := engine.WithSession(context.Background(), engine.NewSession())
			for _, s := range []string{
				"CREATE TABLE s (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(20))",
				"INSERT INTO s (name) VALUES ('a')",
				"BEGIN",
				"INSERT INTO s (name) VALUES ('b')", "INSERT INTO s (name) VALUES ('c')",
				"INSERT INTO s (name) VALUES ('d')", "INSERT INTO s (name) VALUES ('e')",
				"INSERT INTO s (name) VALUES ('f')", "INSERT INTO s (name) VALUES ('g')",
			} {
				if _, err := db.Exec(ctx, s); err != nil {
					t.Fatalf("%s: %v", s, err)
				}
			}
			for _, q := range []string{
				"SELECT id FROM s",
				"SELECT id FROM (SELECT id FROM s) x",
				"SELECT id FROM s WHERE name > ''",
				"SELECT s.id FROM s JOIN s s2 ON s2.id = s.id",
			} {
				rows, err := db.Query(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				var got []string
				for rows.Next() {
					var v interface{}
					if err := rows.Scan(&v); err != nil {
						t.Fatal(err)
					}
					got = append(got, fmt.Sprint(v))
				}
				rows.Close()
				if g := strings.Join(got, ","); g != "1,2,3,4,5,6,7" {
					t.Errorf("%s in a transaction = %s, want 1,2,3,4,5,6,7", q, g)
				}
			}
			if _, err := db.Exec(ctx, "COMMIT"); err != nil {
				t.Fatal(err)
			}
		})
	}
}
