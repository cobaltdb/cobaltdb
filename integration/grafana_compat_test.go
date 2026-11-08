package integration

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Grafana 11's migrations failed against cobaltdb-server:
//   - ALTER TABLE user DEFAULT CHARACTER SET utf8mb4 COLLATE
//     utf8mb4_unicode_ci, MODIFY ... was a parse error (a table option
//     followed by another action), and ALTER TABLE's DEFAULT CHARSET /
//     COLLATE / COMMENT table options were ignored;
//   - renaming a table whose primary key has a case-insensitive column
//     and creating it again failed with "Duplicate key name
//     'correlation__pk_ci'": the hidden index enforcing the key kept the
//     old table's name, and DROP PRIMARY KEY of the renamed table looked
//     it up under the new name.
//
// SHOW CREATE TABLE also wrote column collations unlike MySQL 8, which
// writes CHARACTER SET and COLLATE for a declared collation and COLLATE for
// an inherited one that is not its character set's default. Expected values
// are MySQL 8.4's.
func TestGrafanaSchemaShapes(t *testing.T) {
	path := t.TempDir() + "/gf.db"
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	exec := func(s string) error {
		_, err := db.Exec(ctx, s)
		return err
	}
	rows := func(q string) string {
		t.Helper()
		r, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		cols := r.Columns()
		var out []string
		for r.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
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
	for _, s := range []string{
		"CREATE TABLE tu (id INT PRIMARY KEY, login VARCHAR(100), email VARCHAR(100)) DEFAULT CHARSET=latin1",
		"ALTER TABLE tu DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci, " +
			"MODIFY login VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL, " +
			"MODIFY email VARCHAR(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL",
		"ALTER TABLE tu COMMENT = 'users', ENGINE=InnoDB",
		"ALTER TABLE tu ADD COLUMN extra VARCHAR(10)",
		"CREATE TABLE tc (id INT PRIMARY KEY, a VARCHAR(5), b VARCHAR(5) COLLATE utf8mb4_bin, c VARCHAR(5) CHARACTER SET utf8mb4) DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci",
		// The case-insensitive primary key's hidden index after a rename.
		"CREATE TABLE corr (uid VARCHAR(40) COLLATE utf8mb4_unicode_ci NOT NULL, org_id BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (uid, org_id))",
		"INSERT INTO corr VALUES ('a', 1)",
		"RENAME TABLE corr TO corr_tmp",
		"CREATE TABLE corr (uid VARCHAR(40) COLLATE utf8mb4_unicode_ci NOT NULL, org_id BIGINT NOT NULL DEFAULT 0, PRIMARY KEY (uid, org_id))",
		"INSERT INTO corr SELECT * FROM corr_tmp",
		"INSERT INTO corr_tmp VALUES ('b', 1)",
	} {
		if err := exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, s := range []string{"INSERT INTO corr VALUES ('A', 1)", "INSERT INTO corr_tmp VALUES ('B', 1)"} {
		var dup *catalog.DuplicateKeyError
		if err := exec(s); !errors.As(err, &dup) || dup.Key != "PRIMARY" {
			t.Errorf("%s: %v, want a duplicate entry for key PRIMARY", s, err)
		}
	}
	check := func(when string) {
		t.Helper()
		for q, want := range map[string]string{
			"SELECT TABLE_NAME, TABLE_COLLATION, TABLE_COMMENT FROM information_schema.TABLES WHERE TABLE_NAME IN ('tu', 'tc') ORDER BY TABLE_NAME": "tc utf8mb4_unicode_ci |tu utf8mb4_unicode_ci users",
			"SELECT COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tu' ORDER BY ORDINAL_POSITION":                  "id <nil>|login utf8mb4_unicode_ci|email utf8mb4_unicode_ci|extra utf8mb4_unicode_ci",
			"SELECT COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_NAME = 'tc' ORDER BY ORDINAL_POSITION":                  "id <nil>|a utf8mb4_unicode_ci|b utf8mb4_bin|c utf8mb4_0900_ai_ci",
			"SELECT uid FROM corr_tmp ORDER BY uid": "a|b",
		} {
			if got := rows(q); got != want {
				t.Errorf("%s: %s = %q, want %q", when, q, got, want)
			}
		}
		for table, wants := range map[string][]string{
			"tu": {
				"`login` varchar(190) CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci NOT NULL,",
				"`extra` varchar(10) COLLATE utf8mb4_unicode_ci DEFAULT NULL,",
				") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='users'",
			},
			"tc": {
				"`a` varchar(5) COLLATE utf8mb4_unicode_ci DEFAULT NULL,",
				"`b` varchar(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin DEFAULT NULL,",
				"`c` varchar(5) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci DEFAULT NULL,",
			},
		} {
			create := rows("SHOW CREATE TABLE " + table)
			for _, want := range wants {
				if !strings.Contains(create, want) {
					t.Errorf("%s: SHOW CREATE TABLE %s lacks %s:\n%s", when, table, want, create)
				}
			}
		}
	}
	check("created")
	// ALTER TABLE's table options are undone by ROLLBACK.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "ALTER TABLE tu COMMENT 'changed' COLLATE utf8mb4_bin"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check("rolled back")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	check("reopened")
	// DROP PRIMARY KEY of the renamed table drops its hidden index too.
	if err := exec("ALTER TABLE corr_tmp DROP PRIMARY KEY"); err != nil {
		t.Fatal(err)
	}
	if err := exec("INSERT INTO corr_tmp VALUES ('A', 1)"); err != nil {
		t.Errorf("insert after DROP PRIMARY KEY of the renamed table: %v", err)
	}
}
