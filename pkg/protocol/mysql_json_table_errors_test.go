package protocol

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// JSON_TABLE's ON ERROR / ON EMPTY errors, document syntax errors and
// repeated column names are MySQL's codes and texts.
func TestJSONTableErrorsAsMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	cases := []struct {
		q    string
		code uint16
		text string
	}{
		{`SELECT * FROM JSON_TABLE('[{"a":"abc"}]', '$[*]' COLUMNS (a INT PATH '$.a' ERROR ON ERROR)) t`, 3156, "Invalid JSON value for CAST to INTEGER from column a at row 1"},
		{`SELECT * FROM JSON_TABLE('[{"a":"1e2"}]', '$[*]' COLUMNS (a INT PATH '$.a' ERROR ON ERROR)) t`, 3156, "CAST to INTEGER"},
		{`SELECT * FROM JSON_TABLE('[{"a":"x"}]', '$[*]' COLUMNS (a DOUBLE PATH '$.a' ERROR ON ERROR)) t`, 3156, "CAST to DOUBLE"},
		{`SELECT * FROM JSON_TABLE('[{}]', '$[*]' COLUMNS (a INT PATH '$.a' ERROR ON EMPTY)) t`, 3665, "Missing value for JSON_TABLE column 'a'"},
		{`SELECT * FROM JSON_TABLE('[{"a":[1,2]}]', '$[*]' COLUMNS (a INT PATH '$.a[*]' ERROR ON ERROR)) t`, 3666, "Can't store an array or an object in the scalar JSON_TABLE column 'a'"},
		{`SELECT * FROM JSON_TABLE('[{"a":{"b":1}}]', '$[*]' COLUMNS (a VARCHAR(5) PATH '$.a' ERROR ON ERROR)) t`, 3666, "scalar JSON_TABLE column"},
		{`SELECT * FROM JSON_TABLE('[{"a":300}]', '$[*]' COLUMNS (a TINYINT PATH '$.a' ERROR ON ERROR)) t`, 3669, "Value is out of range for JSON_TABLE's column 'a'"},
		{`SELECT * FROM JSON_TABLE('[{"a":"abcdefg"}]', '$[*]' COLUMNS (a VARCHAR(3) PATH '$.a' ERROR ON ERROR)) t`, 3669, "out of range for JSON_TABLE"},
		{`SELECT * FROM JSON_TABLE('[1}', '$' COLUMNS (a INT PATH '$')) t`, 3141, `Invalid JSON text in argument 1 to function json_table: "Missing a comma or ']' after an array element." at position 2.`},
		{`SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (a INT PATH '$', NESTED PATH '$' COLUMNS (A INT PATH '$'))) t`, 1060, "Duplicate column name 'a'"},
	}
	for _, c := range cases {
		rows, err := db.Query(ctx, c.q)
		if err == nil {
			rows.Close()
			t.Errorf("%s: no error", c.q)
			continue
		}
		code, msg := mysqlErrorText(err, "")
		if code != c.code || !strings.Contains(msg, c.text) {
			t.Errorf("%s: %d %q, want %d %q", c.q, code, msg, c.code, c.text)
		}
	}
	// NULL ON ERROR (the default) still reads such values as NULL.
	rows, err := db.Query(ctx, `SELECT IF(a IS NULL, 1, 0) FROM JSON_TABLE('[{"a":"1e2"},{"a":[1]}]', '$[*]' COLUMNS (a INT PATH '$.a')) t`)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil || v != 1 {
			t.Errorf("row %d: %v %v, want NULL", n, v, err)
		}
		n++
	}
	rows.Close()
}
