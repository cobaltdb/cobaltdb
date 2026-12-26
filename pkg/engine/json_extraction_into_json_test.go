package engine

import "testing"

// A JSON extraction written to a JSON column keeps its JSON type, as in
// MySQL 8.4: a string is stored as that string ("a"), where its bare text
// was parsed as JSON and refused (3140), and a double stays a DOUBLE.
func TestJSONExtractionIntoJSONColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE src (j JSON)",
		`INSERT INTO src VALUES ('{"k": "a", "d": 2.0, "a": [1, "x"]}')`,
		"CREATE TABLE dst (id INT AUTO_INCREMENT PRIMARY KEY, q JSON)",
		"INSERT INTO dst (q) SELECT j->'$.k' FROM src",
		"INSERT INTO dst (q) SELECT JSON_EXTRACT(j, '$.d') FROM src",
		"INSERT INTO dst (q) SELECT (SELECT j->'$.k' FROM src)",
		"INSERT INTO dst (q) SELECT x.v FROM (SELECT j->'$.k' v FROM src) x",
		"INSERT INTO dst (q) SELECT j->'$.k' FROM src UNION ALL SELECT j->'$.a' FROM src",
		`INSERT INTO dst (q) VALUES (JSON_EXTRACT('{"k": "b"}', '$.k'))`,
		"INSERT INTO dst (q) SELECT j FROM src",
		"UPDATE dst SET q = q->'$.k' WHERE JSON_TYPE(q) = 'OBJECT'",
		"CREATE TABLE ctas AS SELECT j->'$.k' k, j->'$.d' d FROM src",
	)
	got := queryRowsText(t, db, ctx, "SELECT JSON_TYPE(q), CAST(q AS CHAR) FROM dst ORDER BY id")
	want := `STRING,"a" DOUBLE,2.0 STRING,"a" STRING,"a" STRING,"a" ARRAY,[1, "x"] STRING,"b" STRING,"a"`
	if got != want {
		t.Errorf("got %s\nwant %s", got, want)
	}
	got = queryRowsText(t, db, ctx, "SELECT JSON_TYPE(k), JSON_TYPE(d) FROM ctas")
	if want := "STRING,DOUBLE"; got != want {
		t.Errorf("ctas: got %s, want %s", got, want)
	}
}
