package engine

import (
	"strings"
	"testing"
)

// TestIntegerTextArgumentWarnings: CHAR codes, CONV bases and INTERVAL
// amounts read from text warn 1292 as MySQL's val_int does (a SECOND
// amount as a DECIMAL), and CAST of a DECIMAL past BIGINT warns too.
func TestIntegerTextArgumentWarnings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, value, warning string }{
		{"SELECT CHAR('65x')", "A", "Truncated incorrect INTEGER value: '65x'"},
		{"SELECT CONV('1', 'x', 10)", "<nil>", "Truncated incorrect INTEGER value: 'x'"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL '2x' DAY)", "2024-01-03", "Truncated incorrect INTEGER value: '2x'"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL '1.5x' SECOND)", "2024-01-01 00:00:01.500000", "Truncated incorrect DECIMAL value: '1.5x'"},
		{"SELECT CAST(99999999999999999999 AS UNSIGNED)", "18446744073709551615", "Truncated incorrect DECIMAL value: '99999999999999999999'"},
		{"SELECT CAST(-99999999999999999999 AS SIGNED)", "-9223372036854775808", "Truncated incorrect DECIMAL value: '-99999999999999999999'"},
		{"SELECT CAST(-1.5 AS UNSIGNED)", "18446744073709551614", ""},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.value {
			t.Errorf("%s = %s, want %s", c.q, got, c.value)
		}
		// The code comes from the protocol's mapping (1292 on the wire).
		want := "<nil>"
		if c.warning != "" {
			want = c.warning
		}
		got := "<nil>"
		if text := queryRowsText(t, db, ctx, "SHOW WARNINGS"); text != "" {
			if parts := strings.SplitN(text, ",", 3); len(parts) == 3 {
				got = parts[2]
			}
		}
		if got != want {
			t.Errorf("%s: warnings %q, want %q", c.q, got, want)
		}
	}
}

// TestUpdateIgnoreSkippedRowsCountAsMatched: a row UPDATE IGNORE skips is
// still matched ("Rows matched: 1  Changed: 0"), as in MySQL.
func TestUpdateIgnoreSkippedRowsCountAsMatched(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE ui (id INT PRIMARY KEY, a INT UNIQUE)",
		"INSERT INTO ui VALUES (1, 1), (2, 2)",
	)
	res, err := db.Exec(ctx, "UPDATE IGNORE ui SET a = 2 WHERE a = 1")
	if err != nil {
		t.Fatal(err)
	}
	if res.RowsAffected != 1 || res.ChangedRows() != 0 || !res.IsUpdate() {
		t.Fatalf("matched %d changed %d update %v, want 1 0 true", res.RowsAffected, res.ChangedRows(), res.IsUpdate())
	}
}

// TestTimeExpressionAgainstText: a TIME expression compared with text
// compares the strings, as in MySQL (CAST('10:00' AS TIME) > '9:00' is
// false), while a TIME column converts a constant to TIME.
func TestTimeExpressionAgainstText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE tt (t TIME, s VARCHAR(10))",
		"INSERT INTO tt VALUES ('10:00:00', '9:00')",
	)
	q := "SELECT CAST('10:00' AS TIME) > '9:00', TIME '10:00' = '10:00', CAST('10:00' AS TIME) = '10:00:00', t > '9:00', t = '10:00', CAST(t AS TIME) > s, CAST(s AS TIME) < t FROM tt"
	if got, want := queryRowsText(t, db, ctx, q), "false,false,true,true,true,false,true"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// TestFractionPastMicrosecondsRounds: a date-time text with more than six
// fractional digits rounds to microseconds, as MySQL's str_to_datetime
// does; TIME() rounds the time of day alone.
func TestFractionPastMicrosecondsRounds(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT TIME('2024-01-01 23:59:59.9999995'), DATE('2024-01-01 23:59:59.9999995'), TIMESTAMP('2024-01-01 23:59:59.9999995'), TIME('2024-01-01 10:00:00.1234567')"
	if got, want := queryRowsText(t, db, ctx, q), "24:00:00.000000,2024-01-02,2024-01-02 00:00:00.000000,10:00:00.123457"; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}

// TestJSONFunctionArity: JSON functions called with a wrong number of
// arguments are MySQL's 1582 at parse time, naming the function as
// written.
func TestJSONFunctionArity(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, name := range map[string]string{
		"SELECT JSON_OBJECT('a', 1, 'b')":    "JSON_OBJECT",
		"SELECT JSON_SET('[1]', '$[0]')":     "JSON_SET",
		"SELECT json_keys('{}', '$', '$')":   "json_keys",
		"SELECT Json_Extract('[1]')":         "Json_Extract",
		"SELECT abs(1, 2)":                   "abs",
		"SELECT JSON_CONTAINS('1')":          "JSON_CONTAINS",
		"SELECT JSON_MERGE_PATCH('[1]')":     "JSON_MERGE_PATCH",
		"SELECT JSON_SEARCH('[]', 'one')":    "JSON_SEARCH",
		"SELECT JSON_ARRAY_INSERT('[1]', 1)": "JSON_ARRAY_INSERT",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "Incorrect parameter count in the call to native function '"+name+"'") {
			t.Errorf("%s: %v", q, err)
		}
	}
}

// TestCTEDefinitionErrors: a CTE column list of the wrong length is 1353
// (also for a select list with *), and a CTE name repeated in one WITH
// is 1066, as in MySQL.
func TestCTEDefinitionErrors(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"WITH c(a, b) AS (SELECT 1) SELECT * FROM c":                       "SELECT list and column names list have different column counts",
		"WITH c(a) AS (SELECT * FROM (SELECT 1 x, 2 y) t) SELECT * FROM c": "SELECT list and column names list have different column counts",
		"WITH c AS (SELECT 1), c AS (SELECT 2) SELECT 1":                   "Not unique table/alias: 'c'",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
}

// TestGroupByAggregateSelectItem: GROUP BY an aggregate expression equal
// to a select item is 1056 naming the item, as MySQL's find_item_in_list
// finds it; any other aggregate there stays 1111.
func TestGroupByAggregateSelectItem(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE g1 (id INT PRIMARY KEY, k VARCHAR(5), v INT)")
	for q, want := range map[string]string{
		"SELECT k, sum(v) FROM g1 GROUP BY SUM(v)":     "Can't group on 'sum(v)'",
		"SELECT k, SUM(v) x FROM g1 GROUP BY SUM(v)":   "Can't group on 'x'",
		"SELECT k, SUM(g1.v) FROM g1 GROUP BY SUM(v)":  "Can't group on 'SUM(g1.v)'",
		"SELECT k, SUM(v)+1 FROM g1 GROUP BY SUM(v)+1": "Can't group on 'SUM(v)+1'",
		"SELECT k FROM g1 GROUP BY SUM(v)":             "Invalid use of group function",
		"SELECT k, SUM(v) FROM g1 GROUP BY SUM(v) + 2": "Invalid use of group function",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
}

// TestCastLengthTruncationWarns: CAST(x AS CHAR(n)) and BINARY(n) of a
// longer value warn 1292 as MySQL does, an error in a strict data change.
func TestCastLengthTruncationWarns(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE clt (s VARCHAR(9))", "INSERT INTO clt VALUES ('abcdef')")
	rows, err := db.Query(ctx, "SELECT CAST(123 AS CHAR(2)), CAST('abcdef' AS BINARY(2)), CAST('ab' AS CHAR(5))")
	if err != nil {
		t.Fatal(err)
	}
	rows.Close()
	w, err := db.Query(ctx, "SHOW WARNINGS")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for w.Next() {
		var level, msg string
		var code int64
		if err := w.Scan(&level, &code, &msg); err != nil {
			t.Fatal(err)
		}
		got = append(got, msg)
	}
	w.Close()
	want := "Truncated incorrect CHAR(2) value: '123'|Truncated incorrect BINARY(2) value: 'abcdef'"
	if strings.Join(got, "|") != want {
		t.Errorf("warnings %q, want %q", strings.Join(got, "|"), want)
	}
	if _, err := db.Exec(ctx, "UPDATE clt SET s = CAST(s AS CHAR(2))"); err == nil || !strings.Contains(err.Error(), "Truncated incorrect CHAR(2) value: 'abcdef'") {
		t.Errorf("strict UPDATE: %v", err)
	}
}
