package integration

import "testing"

// String functions read a JSON extraction (j->'$.k', JSON_EXTRACT) as its
// JSON text in MySQL: LENGTH(j->'$.k') of the string "v" is 3 and CONCAT
// gives '"v"'. They read the unquoted string instead.
func TestJSONExtractionInStringFunctions(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, '{"k":"v","n":1,"b":true,"o":{"a":[1,"x"]},"z":null}')`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"string", "SELECT LENGTH(j->'$.k'), CONCAT('<', j->'$.k', '>'), UPPER(j->'$.k'), j->>'$.k' FROM t", `3|<"v">|"V"|v`},
		{"other types", "SELECT CONCAT(j->'$.n'), CONCAT(j->'$.b'), CONCAT(j->'$.o'), CONCAT(j->'$.z'), CONCAT(j->'$.none') FROM t", `1|true|{"a": [1, "x"]}|null|NULL`},
		{"json_extract", `SELECT LENGTH(JSON_EXTRACT(j, '$.k')), JSON_UNQUOTE(j->'$.k'), j->'$.k' = 'v' FROM t`, "3|v|true"},
	})
}

// ROUND, FLOOR and CEIL of an integer computed through float64 and lost
// BIGINT digits: ROUND(9223372036854775807) was -9223372036854775808.
func TestIntegerRoundingIsExact(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"bigint", "SELECT ROUND(9223372036854775807), ROUND(9223372036854775807, -2), FLOOR(9223372036854775807), CEIL(-9223372036854775807)", "9223372036854775807|9223372036854775800|9223372036854775807|-9223372036854775807"},
		{"half away from zero", "SELECT ROUND(15, -1), ROUND(-15, -1), ROUND(14, -1), ROUND(-2, -1), ROUND(5, -20)", "20|-20|10|0|0"},
	})
}

// GROUP_CONCAT of a JSON extraction concatenated unquoted strings, and
// MIN/MAX of one were not typed JSON, so clients got v instead of "v".
func TestJSONExtractionInAggregates(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, j JSON)")
	mustExec(t, db, ctx, `INSERT INTO t VALUES (1, '{"k":"v"}'), (2, '{"k":1}')`)
	if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(j->'$.k' ORDER BY id) FROM t"); got != `"v",1` {
		t.Fatalf("group_concat: %s", got)
	}
	rows, err := db.Query(ctx, "SELECT MAX(j->'$.k'), MIN(j->'$.k'), MAX(id) FROM t")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	if got := rows.JSONStringColumns(); len(got) != 3 || !got[0] || !got[1] || got[2] {
		t.Fatalf("JSON string columns: %v", got)
	}
}
