package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// JSON_TABLE was a parse error. The expected results are MySQL 8.4's.
func TestJSONTable(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE jo (id INT PRIMARY KEY, doc JSON)")
	mustExec(t, db, ctx, `INSERT INTO jo VALUES
		(1, '{"name":"a","items":[{"sku":"x","qty":2},{"sku":"y","qty":3.5}]}'),
		(2, '{"name":"b","items":[]}'),
		(3, '{"name":"c","items":[{"sku":"z"}]}')`)

	for _, tc := range []struct{ name, sql, want string }{
		{"literal document",
			`SELECT * FROM JSON_TABLE('[{"a":1,"b":"x"},{"a":2},{"a":"3","b":[1]}]', '$[*]' COLUMNS (rn FOR ORDINALITY, a INT PATH '$.a', b VARCHAR(10) PATH '$.b' DEFAULT '"none"' ON EMPTY, hasb INT EXISTS PATH '$.b')) AS jt`,
			"1|1|x|1;2|2|none|0;3|3|NULL|1"},
		{"lateral, comma join",
			"SELECT jo.id, jt.sku, jt.qty FROM jo, JSON_TABLE(jo.doc, '$.items[*]' COLUMNS (sku VARCHAR(10) PATH '$.sku', qty DECIMAL(5,1) PATH '$.qty')) AS jt ORDER BY jo.id, jt.sku",
			"1|x|2;1|y|3.5;3|z|NULL"},
		{"lateral, LEFT JOIN ON TRUE keeps rows without matches",
			"SELECT jo.id, jt.sku FROM jo LEFT JOIN JSON_TABLE(jo.doc, '$.items[*]' COLUMNS (sku VARCHAR(10) PATH '$.sku')) AS jt ON TRUE ORDER BY jo.id, jt.sku",
			"1|x;1|y;2|NULL;3|z"},
		{"unqualified document column, GROUP BY",
			"SELECT id, COUNT(sku) FROM jo, JSON_TABLE(doc, '$.items[*]' COLUMNS (sku TEXT PATH '$.sku')) jt GROUP BY id ORDER BY id",
			"1|2;3|1"},
		{"sibling NESTED paths",
			`SELECT * FROM JSON_TABLE('{"n":"t","k":[1,2],"m":["p"]}', '$' COLUMNS (n VARCHAR(5) PATH '$.n', NESTED PATH '$.k[*]' COLUMNS (k INT PATH '$'), NESTED PATH '$.m[*]' COLUMNS (m TEXT PATH '$'))) j`,
			"t|1|NULL;t|2|NULL;t|NULL|p"},
		{"JSON column and non-scalar in a text column",
			`SELECT t FROM JSON_TABLE('[{"o":{"x":1}},{"o":5}]', '$[*]' COLUMNS (o JSON PATH '$.o', t VARCHAR(10) PATH '$.o')) j`,
			"NULL;5"},
		{"DEFAULT ON ERROR", `SELECT * FROM JSON_TABLE('[{"a":"zz"}]', '$[*]' COLUMNS (a INT PATH '$.a' DEFAULT '7' ON ERROR)) j`, "7"},
		{"conversion error is NULL", `SELECT * FROM JSON_TABLE('[{"a":"zz"}]', '$[*]' COLUMNS (a INT PATH '$.a')) j`, "NULL"},
		{"booleans and JSON null",
			`SELECT * FROM JSON_TABLE('[{"a":true,"b":null}]', '$[*]' COLUMNS (a INT PATH '$.a', b INT PATH '$.b', c VARCHAR(5) PATH '$.a')) j`,
			"1|NULL|true"},
		{"JOIN without ON, a column named like the table's, jt.*",
			"SELECT jt.* FROM jo JOIN JSON_TABLE(jo.doc, '$' COLUMNS (id INT PATH '$.missing' DEFAULT '0' ON EMPTY, name TEXT PATH '$.name')) jt WHERE jo.id = 2",
			"0|b"},
		{"in a correlated subquery",
			"SELECT jo.id FROM jo WHERE EXISTS (SELECT 1 FROM JSON_TABLE('[1,2]', '$[*]' COLUMNS (v INT PATH '$')) x WHERE x.v = jo.id) ORDER BY jo.id",
			"1;2"},
		{"NULL document gives no rows", "SELECT COUNT(*) FROM JSON_TABLE(NULL, '$[*]' COLUMNS (v INT PATH '$')) x", "0"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}

	rows, err := db.Query(ctx, "SELECT jt.sku FROM jo, JSON_TABLE(jo.doc, '$.items[*]' COLUMNS (sku TEXT PATH '$.sku')) jt LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	if cols := rows.Columns(); len(cols) != 1 || cols[0] != "sku" {
		t.Errorf("column names %q, want [sku]", cols)
	}
	_ = rows.Close()

	if _, err := db.Query(ctx, "SELECT * FROM JSON_TABLE('{bad', '$' COLUMNS (v INT PATH '$')) x"); err == nil ||
		!strings.Contains(err.Error(), "Invalid JSON text in argument 1 to function json_table") {
		t.Errorf("invalid document: %v", err)
	}
	if _, err := db.Query(ctx, "SELECT * FROM JSON_TABLE('[]', '$[*]' COLUMNS (v INT PATH '$')) "); err == nil {
		t.Error("JSON_TABLE without an alias was accepted")
	}
}

// A JSON_TABLE is not a table: authorization must not ask for a grant on
// its generated name, but must see tables its document reads.
func TestJSONTableTablesRead(t *testing.T) {
	for _, tc := range []struct{ sql, want string }{
		{"SELECT * FROM JSON_TABLE('[1]', '$[*]' COLUMNS (v INT PATH '$')) x", ""},
		{"SELECT * FROM t, JSON_TABLE(t.doc, '$[*]' COLUMNS (v INT PATH '$')) x", "t"},
		{"SELECT * FROM JSON_TABLE((SELECT doc FROM secret LIMIT 1), '$[*]' COLUMNS (v INT PATH '$')) x", "secret"},
	} {
		stmt, err := query.Parse(tc.sql)
		if err != nil {
			t.Fatalf("%s: %v", tc.sql, err)
		}
		if got := strings.Join(query.TablesReadBy(stmt), ","); got != tc.want {
			t.Errorf("%s: tables %q, want %q", tc.sql, got, tc.want)
		}
	}
}
