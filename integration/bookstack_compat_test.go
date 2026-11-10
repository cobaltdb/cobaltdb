package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// BookStack's Laravel migrations, compared with the same migrations on
// MySQL 8.4 (information_schema.COLUMNS and STATISTICS), differed in:
//   - `longtext NOT NULL DEFAULT ”` from a non-strict session: MySQL
//     ignores a literal TEXT/BLOB default there (COLUMN_DEFAULT NULL), and
//     a dump with `DEFAULT ”` did not load into MySQL (1101), so SHOW
//     CREATE TABLE writes TEXT/BLOB/JSON defaults as DEFAULT (expr);
//   - a table without a primary key and a NOT NULL UNIQUE key (Laravel's
//     cache and sessions): MySQL reports the key's columns as PRI;
//   - a nullable TEXT with DEFAULT NULL is printed without it, as MySQL
//     does.
func TestBookStackSchemaShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, s := range []string{
		"CREATE TABLE cache (`key` VARCHAR(191) NOT NULL, `value` TEXT NOT NULL, expiration INT NOT NULL)",
		"ALTER TABLE cache ADD UNIQUE cache_key_unique (`key`)",
		"CREATE TABLE c2 (a INT NOT NULL, b INT NOT NULL, c INT, UNIQUE KEY ab (a, b), UNIQUE KEY c (c))",
		"CREATE TABLE c3 (a INT, b INT NOT NULL, UNIQUE KEY a (a), UNIQUE KEY b (b))",
		"CREATE TABLE d1 (id INT PRIMARY KEY, v TEXT DEFAULT ('x'), w TEXT DEFAULT NULL, s TEXT NOT NULL DEFAULT 'strict')",
		"SET SESSION sql_mode = ''",
		"ALTER TABLE d1 ADD md LONGTEXT NOT NULL DEFAULT ''",
		"INSERT INTO d1 (id) VALUES (1)",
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
	for q, want := range map[string]string{
		"SELECT TABLE_NAME, COLUMN_NAME, COLUMN_KEY FROM information_schema.COLUMNS WHERE TABLE_NAME IN ('cache', 'c2', 'c3') ORDER BY TABLE_NAME, ORDINAL_POSITION": "c2 a PRI|c2 b PRI|c2 c UNI|c3 a UNI|c3 b PRI|cache key PRI|cache value |cache expiration ",
		"SELECT COLUMN_NAME, IFNULL(COLUMN_DEFAULT, '-') FROM information_schema.COLUMNS WHERE TABLE_NAME = 'd1' AND COLUMN_NAME IN ('md', 'w') ORDER BY 1":          "md -|w -",
		"SELECT id, v, w, md, s FROM d1": "1 x <nil>  strict",
	} {
		if got := query(q); got != want {
			t.Errorf("%s:\n got %q\nwant %q", q, got, want)
		}
	}
	got := query("SHOW CREATE TABLE d1")
	for _, want := range []string{"`v` text DEFAULT (_utf8mb4'x'),", "`w` text,", "`s` text NOT NULL DEFAULT (_utf8mb4'strict'),", "`md` longtext NOT NULL,"} {
		if !strings.Contains(got, want) {
			t.Errorf("SHOW CREATE TABLE d1 lacks %q:\n%s", want, got)
		}
	}
}
