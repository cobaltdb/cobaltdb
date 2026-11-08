package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MediaWiki 1.43's install and maintenance scripts failed on:
//   - CREATE TABLE `text` (...): the catalog refused names from its own
//     reserved word list even when quoted ("table name "text" is a
//     reserved word"); MySQL does not reserve TEXT at all.
//   - FROM categorylinks STRAIGHT_JOIN page ON ...: STRAIGHT_JOIN was
//     taken as an implicit alias of the first table.
//   - SELECT IF(GET_LOCK('k', 1), UNIX_TIMESTAMP(), NULL): named lock
//     functions were evaluated only as top-level select items ("FUNCTION
//     get_lock does not exist").
func TestMediaWikiStatementShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	for _, s := range []string{
		"CREATE TABLE `text` (old_id INT UNSIGNED AUTO_INCREMENT NOT NULL, old_text MEDIUMBLOB NOT NULL, `json` TEXT, `select` INT, PRIMARY KEY(old_id)) ENGINE=InnoDB, DEFAULT CHARSET=binary",
		"INSERT INTO `text` (old_text, `json`, `select`) VALUES ('hello', '{}', 1)",
		"CREATE TABLE cl (cl_from INT, cl_to VARCHAR(20), PRIMARY KEY (cl_from, cl_to))",
		"CREATE TABLE pg (page_id INT PRIMARY KEY, page_title VARCHAR(20))",
		"INSERT INTO cl VALUES (1, 'A'), (2, 'B')",
		"INSERT INTO pg VALUES (1, 'x'), (2, 'y')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT old_text, `json`, `select` FROM `text`":                                                                         "hello {} 1",
		"SELECT cl_from, page_title FROM `cl` STRAIGHT_JOIN `pg` ON ((cl_from = page_id)) ORDER BY cl_from":                     "1 x|2 y",
		"SELECT IF(GET_LOCK('jq-recycle', 1), 1, NULL) AS acquired, IS_FREE_LOCK('jq-recycle'), RELEASE_LOCK('jq-recycle') + 0": "1 0 1",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		cols := rows.Columns()
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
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
