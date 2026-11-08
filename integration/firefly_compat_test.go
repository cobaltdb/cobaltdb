package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Firefly III's Laravel migrations, compared with the same migrations on
// MySQL 8.4, failed or differed in:
//   - CREATE TABLE `2fa_tokens`: names starting with a digit were refused;
//   - COLUMN_KEY of the first column of a composite UNIQUE key is MUL in
//     MySQL (UNI is for single-column unique keys);
//   - a quoted DECIMAL default (`DECIMAL(32,12) DEFAULT '0'`) reads
//     0.000000000000 in information_schema and SHOW CREATE TABLE.
//
// Expected values are MySQL 8.4's.
func TestFireflySchemaShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE `2fa_tokens` (`id` INT PRIMARY KEY, `1st` INT, `a$b` INT)",
		"INSERT INTO `2fa_tokens` VALUES (1, 2, 3)",
		"CREATE TABLE ab (id INT PRIMARY KEY, account_id INT NOT NULL, title VARCHAR(10), amt DECIMAL(32,12) NOT NULL DEFAULT '0', n INT DEFAULT '5', " +
			"UNIQUE KEY u (account_id, title), UNIQUE KEY t (title))",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	query := func(q string) string {
		t.Helper()
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		var out []string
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
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	if got := query("SELECT `1st`, `a$b` FROM `2fa_tokens`"); got != "2 3" {
		t.Errorf("digit-first names: %q", got)
	}
	if got, want := query("SELECT COLUMN_NAME, COLUMN_KEY, IFNULL(COLUMN_DEFAULT, '-') FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ab' ORDER BY ORDINAL_POSITION"),
		"id PRI -|account_id MUL -|title UNI -|amt  0.000000000000|n  5"; got != want {
		t.Errorf("COLUMNS:\n got %q\nwant %q", got, want)
	}
	if got := query("SHOW CREATE TABLE ab"); !strings.Contains(got, "`amt` decimal(32,12) NOT NULL DEFAULT '0.000000000000',") {
		t.Errorf("SHOW CREATE TABLE ab:\n%s", got)
	}
}
