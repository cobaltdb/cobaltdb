package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// REPLACE on a table with a composite primary key took each key column
// as a key of its own: REPLACE INTO a VALUES (1, 3) deleted every row with
// p = 1, and a multi-row REPLACE kept one row of a hundred (PrestaShop's
// installer filled ps_access with 464 rows and 67 survived, so the back
// office had no module permissions). Only a disk database (buffered
// REPLACE) lost rows; the test runs both kinds. Expected values are MySQL
// 8.4's. An AUTO_INCREMENT column of a composite primary key stored 0 for
// every row instead of the next value (ps_cms_role).
func TestReplaceCompositePrimaryKey(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = t.TempDir() + "/r.db"
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			ctx := context.Background()
			vals := make([]string, 100)
			for i := range vals {
				vals[i] = fmt.Sprintf("('1', '%d')", i+1)
			}
			for _, s := range []string{
				"CREATE TABLE a (p INT UNSIGNED NOT NULL, r INT UNSIGNED NOT NULL, PRIMARY KEY (p, r))",
				"REPLACE INTO a (p, r) VALUES " + strings.Join(vals, ", "),
				"CREATE TABLE b (p INT NOT NULL, r INT NOT NULL, x INT, u INT, PRIMARY KEY (p, r), UNIQUE KEY (u))",
				"INSERT INTO b VALUES (1, 1, 0, 10), (1, 2, 0, 20), (2, 1, 0, 30)",
				"REPLACE INTO b VALUES (1, 3, 5, 40)",
				"REPLACE INTO b VALUES (1, 2, 6, 50)",
				"REPLACE INTO b VALUES (9, 9, 7, 30)", // conflicts on u only
				"INSERT INTO b VALUES (1, 1, 0, 11) ON DUPLICATE KEY UPDATE x = 8",
				// An AUTO_INCREMENT column of a composite key is generated.
				"CREATE TABLE cr (id INT UNSIGNED NOT NULL AUTO_INCREMENT, name VARCHAR(50) NOT NULL, id_cms INT NOT NULL, PRIMARY KEY (id, id_cms), UNIQUE KEY name (name))",
				"INSERT INTO cr (name, id_cms) VALUES ('LEGAL_CONDITIONS', 3)",
				"INSERT INTO cr (name, id_cms) VALUES ('LEGAL_NOTICE', 2), ('X', 2)",
				"INSERT INTO cr VALUES (10, 'Y', 1)",
				"INSERT INTO cr VALUES (NULL, 'Z', 1), (0, 'W', 1)",
				"INSERT INTO cr (id, name, id_cms) VALUES (DEFAULT, 'V', 5)",
			} {
				if _, err := db.Exec(ctx, s); err != nil {
					t.Fatalf("%s: %v", s, err)
				}
			}
			for q, want := range map[string]string{
				"SELECT COUNT(*) FROM a":                 "100",
				"SELECT p, r, x, u FROM b ORDER BY p, r": "1 1 8 10|1 2 6 50|1 3 5 40|9 9 7 30",
				"SELECT id, name FROM cr ORDER BY id":    "1 LEGAL_CONDITIONS|2 LEGAL_NOTICE|3 X|10 Y|11 Z|12 W|13 V",
			} {
				rows, err := db.Query(ctx, q)
				if err != nil {
					t.Fatal(err)
				}
				var got []string
				cols := len(rows.Columns())
				for rows.Next() {
					vals := make([]interface{}, cols)
					ptrs := make([]interface{}, cols)
					for i := range vals {
						ptrs[i] = &vals[i]
					}
					if err := rows.Scan(ptrs...); err != nil {
						t.Fatal(err)
					}
					var parts []string
					for _, v := range vals {
						parts = append(parts, fmt.Sprint(v))
					}
					got = append(got, strings.Join(parts, " "))
				}
				rows.Close()
				if strings.Join(got, "|") != want {
					t.Errorf("%s = %q, want %q", q, strings.Join(got, "|"), want)
				}
			}
		})
	}
}
