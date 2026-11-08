package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ALTER TABLE ... DROP of a primary key column failed ("cannot drop
// PRIMARY KEY column"); MySQL takes the column out of the key first: a key
// of that column alone is dropped (AUTO_INCREMENT or not), a composite key
// keeps its other columns, and rows that then collide fail the statement
// with 1062. BookStack's Laravel migrations drop an increments() id.
// Expected values are MySQL 8.4's.
func TestAlterTableDropPrimaryKeyColumn(t *testing.T) {
	db, err := engine.Open(t.TempDir()+"/dpk.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	exec := func(s string) error {
		_, err := db.Exec(ctx, s)
		return err
	}
	for _, s := range []string{
		"CREATE TABLE jp (id INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY, role_id INT, entity_id INT)",
		"INSERT INTO jp (role_id, entity_id) VALUES (1, 10), (2, 20)",
		"ALTER TABLE jp DROP id",
		"INSERT INTO jp VALUES (3, 30)",
		"CREATE TABLE ck2 (a INT NOT NULL, b INT NOT NULL, c INT, PRIMARY KEY (a, b))",
		"INSERT INTO ck2 VALUES (1, 1, 5), (2, 2, 6)",
		"ALTER TABLE ck2 DROP b",
		"CREATE TABLE ck (a INT NOT NULL, b INT NOT NULL, c INT, PRIMARY KEY (a, b))",
		"INSERT INTO ck VALUES (1, 1, 5), (1, 2, 6)",
	} {
		if err := exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if err := exec("ALTER TABLE ck DROP b"); err == nil || !strings.Contains(err.Error(), "duplicate entry '1'") {
		t.Errorf("dropping a key column that leaves duplicates: %v, want a duplicate entry error", err)
	}
	if err := exec("INSERT INTO ck2 VALUES (2, 7)"); err == nil {
		t.Error("ck2's remaining key (a) accepted a duplicate")
	}
	for q, want := range map[string]string{
		"SELECT role_id, entity_id FROM jp ORDER BY role_id":                                                        "1 10|2 20|3 30",
		"SELECT * FROM ck2 ORDER BY a":                                                                              "1 5|2 6",
		"SELECT * FROM ck ORDER BY b":                                                                               "1 1 5|1 2 6",
		"SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_NAME = 'jp'":                                "0",
		"SELECT COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'ck2' AND INDEX_NAME = 'PRIMARY'": "a",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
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
}
