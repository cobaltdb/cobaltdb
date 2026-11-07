package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// Function results that differed from MySQL 8.4 (the expected rows are
// MySQL's):
//   - INSTR, LOCATE, POSITION, FIELD, STRCMP and FIND_IN_SET compared
//     byte-wise on a case-insensitive column (INSTR(name, 'g') found no
//     'G');
//   - a JSON null at a path was returned as SQL NULL, so `j->'$.w' IS
//     NULL` was true and ->> gave NULL instead of 'null';
//   - QUOTE doubled quotes (SQLite's form) instead of escaping them.
func TestMySQLFunctionSemantics(t *testing.T) {
	ctx := context.Background()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		"CREATE TABLE e (id INT PRIMARY KEY, nm VARCHAR(20) COLLATE utf8mb4_general_ci, cs VARCHAR(20) COLLATE utf8mb4_bin, j JSON)",
		`INSERT INTO e VALUES (1,'Widget','Widget','{"w":null,"a":[]}'),(2,'gadget','gadget','{"w":2,"a":[null]}')`,
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT id, INSTR(nm, 'g'), LOCATE('G', nm), POSITION('W' IN nm), FIELD(nm, 'GADGET', 'widget'), STRCMP(nm, 'WIDGET'), FIND_IN_SET(nm, 'x,WIDGET,GADGET'), INSTR(cs, 'g'), STRCMP(cs, 'WIDGET') FROM e ORDER BY id",
			"1 4 4 1 2 0 2 4 1|2 1 1 0 1 -1 3 1 1"},
		{"SELECT id, j->'$.w' IS NULL, j->>'$.w', JSON_TYPE(j->'$.w'), j->'$.nope' IS NULL, j->'$.a[0]' IS NULL, j->>'$.a[0]', COALESCE(j->'$.w', 'd') FROM e ORDER BY id",
			"1 0 null NULL 1 1 <nil> null|2 0 2 INTEGER 1 0 null 2"},
		{`SELECT QUOTE('it''s'), QUOTE('a\\b'), QUOTE(5), QUOTE(NULL), HEX(QUOTE(CHAR(0))), HEX(QUOTE(CHAR(26)))`,
			`'it\'s' 'a\\b' '5' NULL 275C3027 275C5A27`},
	} {
		rows, err := db.Query(ctx, c.sql)
		if err != nil {
			t.Fatal(c.sql, err)
		}
		cols := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			parts := make([]string, len(vals))
			for i, v := range vals {
				switch x := v.(type) {
				case bool:
					parts[i] = "0"
					if x {
						parts[i] = "1"
					}
				default:
					parts[i] = fmt.Sprint(x)
				}
			}
			out = append(out, strings.Join(parts, " "))
		}
		rows.Close()
		if got := strings.Join(out, "|"); got != c.want {
			t.Errorf("%s\n got %s\nwant %s", c.sql, got, c.want)
		}
	}
}
