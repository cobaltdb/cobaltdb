package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// An extracted JSON value written to a DATE/DATETIME/TIME column follows
// MySQL: a JSON string is its text (its quoted JSON text was refused with
// 1292 by DATETIME and TIME columns), any other JSON value is 3156 (the
// error of a strict data change, else a warning and NULL). A qualified
// column takes -> and ->> (t.doc->'$.k' was a syntax error). Values are
// MySQL 8.4's.
func TestJSONValuesIntoTemporalColumns(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE jt (id INT PRIMARY KEY, d DATE, t TIME, dt DATETIME(3), j JSON)")
	mustExec(t, db, sess, `INSERT INTO jt (id, j) VALUES (1, '{"a": 2.5, "b": "2024-01-02", "t": "10:30", "x": "2024-01-02 10:00:00.5"}')`)
	mustExec(t, db, sess, "INSERT INTO jt (id, d, t, dt) SELECT 2, j->'$.b', j->'$.t', j->'$.x' FROM jt WHERE id = 1")
	mustExec(t, db, sess, `INSERT INTO jt (id, t, dt) VALUES (3, JSON_EXTRACT('["10:30"]', '$[0]'), JSON_EXTRACT('{"a": "2024-01-02 10:00:00"}', '$.a'))`)
	mustExec(t, db, sess, "UPDATE jt a JOIN jt b ON b.id = 1 SET a.dt = b.j->'$.x', a.d = b.j->>'$.b' WHERE a.id = 3")
	const invalid = "Invalid JSON value for CAST to DATE/TIME/DATETIME/TIMESTAMP from column json_extract at row "
	for sql, want := range map[string]string{
		"INSERT INTO jt (id, d) SELECT 4, j->'$.a' FROM jt WHERE id = 1":                    invalid + "1",
		"INSERT INTO jt (id, d) VALUES (5, '2024-01-01'), (6, JSON_EXTRACT('[1]', '$[0]'))": invalid + "2",
		"INSERT INTO jt (id, d) VALUES (7, JSON_EXTRACT('[null]', '$[0]'))":                 invalid + "1",
		"UPDATE jt SET t = j->'$.a' WHERE id = 1":                                           invalid + "1",
	} {
		if _, err := db.Exec(sess, sql); err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %q", sql, err, want)
		}
	}
	mustExec(t, db, sess, "INSERT IGNORE INTO jt (id, d) VALUES (8, JSON_EXTRACT('[1]', '$[0]'))")
	if got, want := rowsToStr(t, db, sess, "SHOW WARNINGS"), "Warning|3156|"+invalid+"1"; got != want {
		t.Errorf("INSERT IGNORE warned %q, want %q", got, want)
	}
	for sql, want := range map[string]string{
		"SELECT id, d, t, dt FROM jt WHERE id > 1 ORDER BY id":                                 "2|2024-01-02|10:30:00|2024-01-02 10:00:00.500;3|2024-01-02|10:30:00|2024-01-02 10:00:00.500;8|NULL|NULL|NULL",
		"SELECT t.j->>'$.b', jt.j->'$.a' + 1 FROM jt t JOIN jt ON jt.id = t.id WHERE t.id = 1": "2024-01-02|3.5",
	} {
		if got := rowsToStr(t, db, sess, sql); got != want {
			t.Errorf("%s = %s, want %s", sql, got, want)
		}
	}
}

// A JSON value written to an integer, DOUBLE or DECIMAL column: numbers as
// they are, true/false 1/0, a string by its number when it is exactly one,
// anything else MySQL's 3156 naming the JSON expression (CAST('false' AS
// JSON) failed with 1366, arrays with an error naming Go types). JSON text
// expressions (CAST AS JSON, JSON_OBJECT) follow the same rules into DATE
// columns. Values are MySQL 8.4's.
func TestJSONValuesIntoNumericColumns(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE jn (id INT PRIMARY KEY, i INT, f DOUBLE, dc DECIMAL(6,2), d DATE)")
	mustExec(t, db, sess, `INSERT INTO jn VALUES (1, JSON_EXTRACT('[true]', '$[0]'), JSON_EXTRACT('["1.5"]', '$[0]'), CAST('1.255' AS JSON), CAST('"2024-01-02"' AS JSON))`)
	mustExec(t, db, sess, `INSERT INTO jn (id, i) VALUES (2, CAST('false' AS JSON)), (3, CAST('12' AS JSON))`)
	mustExec(t, db, sess, `INSERT INTO jn (id, i) SELECT 4, JSON_EXTRACT('{"a": 7}', '$.a')`)
	for sql, want := range map[string]string{
		`INSERT INTO jn (id, i) VALUES (5, JSON_EXTRACT('["7x"]', '$[0]'))`:               "Invalid JSON value for CAST to INTEGER from column json_extract at row 1",
		`INSERT INTO jn (id, i) VALUES (5, JSON_EXTRACT('[" 7 "]', '$[0]'))`:              "Invalid JSON value for CAST to INTEGER from column json_extract at row 1",
		`INSERT INTO jn (id, i) VALUES (5, JSON_ARRAY(1))`:                                "Invalid JSON value for CAST to INTEGER from column json_array at row 1",
		`INSERT INTO jn (id, f) VALUES (5, JSON_EXTRACT('["x"]', '$[0]'))`:                "Invalid JSON value for CAST to DOUBLE from column json_extract at row 1",
		`INSERT INTO jn (id, dc) VALUES (5, JSON_EXTRACT('[{}]', '$[0]'))`:                "Invalid JSON value for CAST to DECIMAL from column json_extract at row 1",
		`INSERT INTO jn (id, i) SELECT 5, JSON_EXTRACT('[null]', '$[0]')`:                 "Invalid JSON value for CAST to INTEGER from column json_extract at row 1",
		`INSERT INTO jn (id, d) VALUES (5, JSON_OBJECT('a', 1))`:                          "Invalid JSON value for CAST to DATE/TIME/DATETIME/TIMESTAMP from column json_object at row 1",
		`INSERT INTO jn (id, i) VALUES (5, JSON_UNQUOTE(JSON_EXTRACT('["7x"]', '$[0]')))`: "Data truncated for column 'i'",
	} {
		if _, err := db.Exec(sess, sql); err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %q", sql, err, want)
		}
	}
	if got, want := rowsToStr(t, db, sess, "SELECT id, i, f, dc, d FROM jn ORDER BY id"),
		"1|1|1.5|1.26|2024-01-02;2|0|NULL|NULL|NULL;3|12|NULL|NULL|NULL;4|7|NULL|NULL|NULL"; got != want {
		t.Errorf("rows = %s, want %s", got, want)
	}
}
