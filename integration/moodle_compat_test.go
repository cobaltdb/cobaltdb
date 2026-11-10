package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Moodle 5's installer refused the server and then failed on its schema:
//   - it requires MySQL 8.4 and the server reported 8.0.36 (the engine
//     follows 8.4, the LTS its behavior is compared with);
//   - it requires SHOW VARIABLES LIKE 'innodb_file_per_table' to read ON:
//     SHOW VARIABLES wrote switches as 1/0, where MySQL writes ON/OFF
//     (@@x stays 1/0);
//   - CREATE TABLE ... CONSTRAINT PRIMARY KEY (id): the constraint symbol
//     is optional, and its absence was a parse error.
func TestMoodleServerShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	if _, err := db.Exec(ctx, "CREATE TABLE mdl_config (id BIGINT(10) NOT NULL auto_increment, name VARCHAR(255) NOT NULL DEFAULT '', "+
		"CONSTRAINT  PRIMARY KEY (id), CONSTRAINT UNIQUE KEY mdl_conf_nam_uix (name)) ENGINE = InnoDB DEFAULT COLLATE = utf8mb4_bin ROW_FORMAT=Compressed COMMENT='x'"); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]string{
		"SHOW VARIABLES LIKE 'innodb_file_per_table'": "innodb_file_per_table ON",
		"SHOW VARIABLES LIKE 'autocommit'":            "autocommit ON",
		"SELECT @@innodb_file_per_table":              "1",
		"SELECT VERSION() >= '8.4'":                   "1",
		"SELECT COLUMN_KEY FROM information_schema.COLUMNS WHERE TABLE_NAME = 'mdl_config' ORDER BY ORDINAL_POSITION": "PRI UNI",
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
			for _, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				got = append(got, strings.TrimSpace(strings.ReplaceAll(strings.ReplaceAll(fmt.Sprint(v), "true", "1"), "false", "0")))
			}
		}
		rows.Close()
		if strings.Join(got, " ") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, " "), want)
		}
	}
}

// information_schema queries that name TABLE_NAME build rows for those
// tables only (Moodle's installer read COLUMNS per table, and building
// every table's rows each time made its install take over ten minutes).
// The results must not change: equality, IN and a qualified alias return
// what the unfiltered query does.
func TestInformationSchemaTableNameFilter(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE fa (id INT PRIMARY KEY, x INT UNIQUE, KEY kx (x))",
		"CREATE TABLE fb (id INT PRIMARY KEY, a_id INT, CONSTRAINT fk_fb FOREIGN KEY (a_id) REFERENCES fa (id))",
		"CREATE TABLE FC (id INT PRIMARY KEY)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	count := func(q string) string {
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
			out = append(out, fmt.Sprint(vals...))
		}
		return strings.Join(out, "|")
	}
	for _, c := range []struct{ filtered, unfiltered string }{
		{"SELECT COLUMN_NAME, COLUMN_KEY FROM information_schema.COLUMNS WHERE TABLE_NAME = 'fa' ORDER BY ORDINAL_POSITION",
			"SELECT COLUMN_NAME, COLUMN_KEY FROM information_schema.COLUMNS WHERE CONCAT(TABLE_NAME, '') = 'fa' ORDER BY ORDINAL_POSITION"},
		{"SELECT TABLE_NAME, INDEX_NAME FROM information_schema.STATISTICS WHERE table_name IN ('fa', 'fb') ORDER BY 1, 2",
			"SELECT TABLE_NAME, INDEX_NAME FROM information_schema.STATISTICS WHERE CONCAT(table_name, '') IN ('fa', 'fb') ORDER BY 1, 2"},
		{"SELECT k.CONSTRAINT_NAME, k.REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE k WHERE k.TABLE_NAME = 'fb' AND k.REFERENCED_TABLE_NAME IS NOT NULL",
			"SELECT k.CONSTRAINT_NAME, k.REFERENCED_TABLE_NAME FROM information_schema.KEY_COLUMN_USAGE k WHERE CONCAT(k.TABLE_NAME, '') = 'fb' AND k.REFERENCED_TABLE_NAME IS NOT NULL"},
		{"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_NAME = 'FC'",
			"SELECT TABLE_NAME FROM information_schema.TABLES WHERE CONCAT(TABLE_NAME, '') = 'FC'"},
	} {
		got, want := count(c.filtered), count(c.unfiltered)
		if got != want || want == "" {
			t.Errorf("%s = %q, want %q (unfiltered)", c.filtered, got, want)
		}
	}
	// Table names compare byte-wise, as MySQL's TABLE_NAME (utf8mb3_bin)
	// does: another case finds nothing, filtered or not.
	if got := count("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_NAME = 'fc'"); got != "" {
		t.Errorf("TABLE_NAME = 'fc' found %q", got)
	}
}
