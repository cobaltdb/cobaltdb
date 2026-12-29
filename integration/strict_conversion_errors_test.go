package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A strict data change fails on a conversion MySQL's strict mode makes an
// error (1292): 'abc' = 0 in a DELETE's WHERE, s + 1 over a row holding
// 'abc', CAST('5z' AS SIGNED) in VALUES. Every one was a warning, so
// `DELETE FROM w WHERE s = 0` deleted the 'abc' row ('abc' reads as 0)
// where MySQL refuses the statement and deletes nothing. INSERT IGNORE,
// non-strict sessions and queries keep the warning.
func TestStrictConversionErrors(t *testing.T) {
	memory, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = memory.Close() }()
	disk, err := engine.Open(filepath.Join(t.TempDir(), "conv.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	for name, db := range map[string]*engine.DB{"memory": memory, "disk": disk} {
		ctx := context.Background()
		reset := func() {
			mustExec(t, db, ctx, "DROP TABLE IF EXISTS w")
			mustExec(t, db, ctx, "CREATE TABLE w (id INT PRIMARY KEY, s VARCHAR(10), y INT)")
			mustExec(t, db, ctx, "INSERT INTO w VALUES (1, 'abc', 0), (2, '5x', 0), (3, '7', 0)")
		}
		state := func() string {
			return rowsToStr(t, db, ctx, "SELECT COUNT(*), SUM(y) FROM w")
		}
		for sql, want := range map[string]string{
			"DELETE FROM w WHERE s = 0":                             "Truncated incorrect DOUBLE value: 'abc'",
			"DELETE FROM w WHERE s IN (1, 2)":                       "Truncated incorrect DOUBLE value: 'abc'",
			"UPDATE w SET y = 1 WHERE s = 5":                        "Truncated incorrect DOUBLE value: 'abc'",
			"UPDATE w SET y = s + 1":                                "Truncated incorrect DOUBLE value: 'abc'",
			"UPDATE w SET y = 2 WHERE s BETWEEN 1 AND 3":            "Truncated incorrect DOUBLE value: 'abc'",
			"INSERT INTO w SELECT id + 10, s, y FROM w WHERE s = 0": "Truncated incorrect DOUBLE value: 'abc'",
			"INSERT INTO w VALUES (9, 'q', CAST('5z' AS SIGNED))":   "Truncated incorrect INTEGER value: '5z'",
			"INSERT INTO w VALUES (9, 'q', '3x' + 1)":               "Truncated incorrect DOUBLE value: '3x'",
			"INSERT INTO w VALUES (9, LEFT('abc', 'x'), 0)":         "Truncated incorrect INTEGER value: 'x'",
			"UPDATE w SET s = REPEAT('a', '2z')":                    "Truncated incorrect INTEGER value: '2z'",
		} {
			reset()
			_, err := db.Exec(ctx, sql)
			if err == nil || err.Error() != want {
				t.Errorf("%s: %s: err = %v, want %q", name, sql, err, want)
			}
			if got := state(); got != "3|0" {
				t.Errorf("%s: %s left %s, want the rows unchanged (3|0)", name, sql, got)
			}
		}

		// Allowed: IGNORE, rows the statement never reads, queries.
		reset()
		mustExec(t, db, ctx, "INSERT IGNORE INTO w VALUES (9, 'q', '3x' + 1)")
		mustExec(t, db, ctx, "UPDATE w SET y = 4 WHERE id = 3 AND s = 5")
		mustExec(t, db, ctx, "UPDATE w SET y = y + 1 WHERE s = '7'")
		if got, want := state(), "4|5"; got != want {
			t.Errorf("%s: after allowed statements %s, want %s", name, got, want)
		}
		if got := rowsToStr(t, db, ctx, "SELECT COUNT(*) FROM w WHERE s = 0"); got != "2" {
			t.Errorf("%s: SELECT ... WHERE s = 0 counted %s, want 2 (abc and q)", name, got)
		}

		// MySQL reads TEXT/BLOB columns as numbers without a warning
		// (Field_blob::val_real), and misses a VARCHAR value whose length
		// is its leading number's plus twice the length prefix ('ab',
		// '5xy' in a VARCHAR(10): Field_varstring::val_real's check).
		mustExec(t, db, ctx, "DROP TABLE IF EXISTS lt")
		mustExec(t, db, ctx, "CREATE TABLE lt (id INT PRIMARY KEY, body TEXT, b BLOB, s VARCHAR(10), n INT)")
		mustExec(t, db, ctx, "INSERT INTO lt VALUES (1, 'abc', 'abc', 'ab', 0), (2, '7', '7', '5xy', 0)")
		mustExec(t, db, ctx, "UPDATE lt SET n = body + 1")
		mustExec(t, db, ctx, "UPDATE lt SET n = n + 1 WHERE b = 0 OR body IN (0, 1) OR body BETWEEN 0 AND 0")
		mustExec(t, db, ctx, "UPDATE lt SET n = n + 10 WHERE s = 5")
		if got, want := rowsToStr(t, db, ctx, "SELECT id, n FROM lt ORDER BY id"), "1|2;2|18"; got != want {
			t.Errorf("%s: quiet TEXT/VARCHAR conversions gave %s, want %s", name, got, want)
		}
		mustExec(t, db, ctx, "INSERT INTO lt VALUES (3, 'x', 'x', 'abc', 0)")
		if _, err := db.Exec(ctx, "UPDATE lt SET n = 0 WHERE s = 5"); err == nil || err.Error() != "Truncated incorrect DOUBLE value: 'abc'" {
			t.Errorf("%s: VARCHAR 'abc' = 5 in an UPDATE: %v", name, err)
		}
		mustExec(t, db, ctx, "DELETE FROM lt WHERE body = 0") // 'abc' and 'x' read as 0
		if got, want := rowsToStr(t, db, ctx, "SELECT id FROM lt ORDER BY id"), "2"; got != want {
			t.Errorf("%s: DELETE WHERE body = 0 left %s, want %s", name, got, want)
		}

		// In a transaction the failing statement is undone, the others kept.
		reset()
		mustExec(t, db, ctx, "BEGIN")
		mustExec(t, db, ctx, "UPDATE w SET y = 5 WHERE id = 3")
		if _, err := db.Exec(ctx, "UPDATE w SET y = y + 100 WHERE s >= 5 OR id > 0"); err == nil {
			t.Errorf("%s: transaction UPDATE over 'abc' succeeded", name)
		}
		mustExec(t, db, ctx, "COMMIT")
		if got, want := state(), "3|5"; got != want {
			t.Errorf("%s: after the transaction %s, want %s", name, got, want)
		}

		// A non-strict session reads 'abc' as 0 with a warning, as MySQL does.
		reset()
		sess := engine.WithSession(context.Background(), engine.NewSession())
		mustExec(t, db, sess, "SET sql_mode = ''")
		mustExec(t, db, sess, "DELETE FROM w WHERE s = 0")
		if got, want := state(), "2|0"; got != want {
			t.Errorf("%s: non-strict DELETE left %s, want %s", name, got, want)
		}
		if w := rowsToStr(t, db, sess, "SHOW WARNINGS"); !strings.Contains(w, "Truncated incorrect DOUBLE value: 'abc'") {
			t.Errorf("%s: non-strict DELETE warnings: %s", name, w)
		}
	}
}

// A date or time function that cannot read its argument returns NULL
// with MySQL's warning (1292 "Incorrect datetime value", "Truncated
// incorrect time value", 1411 for STR_TO_DATE), which a strict data change
// makes its error: INSERT INTO t (d) VALUES (DATE('2024-13-01')) stored
// NULL. A comparison with a NULL left operand reads no right operand, as
// MySQL's comparators do, so `d = DATE('x')` over a NULL d is no error.
func TestTemporalFunctionArgumentErrors(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE td (id INT PRIMARY KEY, d DATE, y INT, t TIME)")
	mustExec(t, db, ctx, "INSERT INTO td (id) VALUES (100)")
	for sql, want := range map[string]string{
		"INSERT INTO td (id, d) VALUES (1, DATE('2024-13-01'))":            "Incorrect datetime value: '2024-13-01'",
		"INSERT INTO td (id, d) VALUES (2, DATE_ADD('x', INTERVAL 1 DAY))": "Incorrect datetime value: 'x'",
		"INSERT INTO td (id, y) VALUES (3, YEAR('abc'))":                   "Incorrect datetime value: 'abc'",
		"UPDATE td SET d = LAST_DAY('x')":                                  "Incorrect datetime value: 'x'",
		"INSERT INTO td (id, d) SELECT 4, DATE('x')":                       "Incorrect datetime value: 'x'",
		"INSERT INTO td (id, t) VALUES (5, TIME('x'))":                     "Truncated incorrect time value: 'x'",
		"INSERT INTO td (id, y) VALUES (6, HOUR('x'))":                     "Truncated incorrect time value: 'x'",
		"INSERT INTO td (id, d) VALUES (7, STR_TO_DATE('x', '%Y'))":        "Incorrect datetime value: 'x' for function str_to_date",
		"UPDATE td SET y = DATEDIFF('2024-02-30', '2024-01-01')":           "Incorrect datetime value: '2024-02-30'",
	} {
		_, err := db.Exec(ctx, sql)
		if err == nil || err.Error() != want {
			t.Errorf("%s: err = %v, want %q", sql, err, want)
		}
	}
	mustExec(t, db, ctx, "INSERT IGNORE INTO td (id, d) VALUES (8, DATE('x'))")
	mustExec(t, db, ctx, "DELETE FROM td WHERE d = DATE('x')") // d is NULL: DATE('x') is not read
	mustExec(t, db, ctx, "INSERT INTO td (id, y) VALUES (9, HOUR('25:00:00'))")
	if got, want := rowsToStr(t, db, ctx, "SELECT id, d, y FROM td ORDER BY id"), "8|NULL|NULL;9|NULL|25;100|NULL|NULL"; got != want {
		t.Errorf("rows = %s, want %s", got, want)
	}

	sess := engine.WithSession(context.Background(), engine.NewSession())
	for sql, want := range map[string]string{
		"SELECT YEAR('abc')":                           "Warning|1292|Incorrect datetime value: 'abc'",
		"SELECT MINUTE('x')":                           "Warning|1292|Truncated incorrect time value: 'x'",
		"SELECT TIMESTAMPDIFF(DAY, 'x', '2024-01-01')": "Warning|1292|Incorrect datetime value: 'x'",
		"SELECT DATE('2024-01-01')":                    "",
	} {
		rowsToStr(t, db, sess, sql)
		got := rowsToStr(t, db, sess, "SHOW WARNINGS")
		if strings.Contains(want, "|") {
			if !strings.HasPrefix(got, "Warning|") || !strings.HasSuffix(got, want[strings.LastIndex(want, "|")+1:]) {
				t.Errorf("%s: warnings %q, want %q", sql, got, want)
			}
		} else if got != want {
			t.Errorf("%s: warnings %q, want none", sql, got)
		}
	}
}

// CAST(text AS DECIMAL) warned "Truncated incorrect DOUBLE value: 'x'"
// (trimmed) where MySQL says DECIMAL and keeps the text as given, and CAST
// of a column read every value like a literal: MySQL reads a TEXT/BLOB
// column quietly as DECIMAL (1366 when it holds no number) and as DOUBLE
// (with a VARCHAR value its length check misses), so `UPDATE ... WHERE
// CAST(t AS DOUBLE) = 0` over a TEXT 'x' failed (1292) where MySQL
// updates the row.
func TestDecimalCastConversions(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	for sql, want := range map[string]string{
		"SELECT CAST(' x' AS DECIMAL(6,2))":  "Warning|1292|Truncated incorrect DECIMAL value: ' x'",
		"SELECT CAST('1e2z' AS DECIMAL)":     "Warning|1292|Truncated incorrect DECIMAL value: '1e2z'",
		"SELECT CAST(' x' AS DOUBLE)":        "Warning|1292|Truncated incorrect DOUBLE value: ' x'",
		"SELECT CAST(' 2.5 ' AS DECIMAL(3))": "",
	} {
		rowsToStr(t, db, sess, sql)
		if got := rowsToStr(t, db, sess, "SHOW WARNINGS"); got != want {
			t.Errorf("%s: warnings %q, want %q", sql, got, want)
		}
	}
	if _, err := db.Exec(sess, "CREATE TABLE cdt (id INT PRIMARY KEY, d DECIMAL(5,2))"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(sess, "INSERT INTO cdt VALUES (1, CAST('3x' AS DECIMAL(5,2)))"); err == nil || err.Error() != "Truncated incorrect DECIMAL value: '3x'" {
		t.Errorf("strict INSERT of CAST('3x' AS DECIMAL): %v", err)
	}

	mustExec(t, db, sess, "CREATE TABLE cdc (id INT PRIMARY KEY, s VARCHAR(10), t TEXT, b BLOB)")
	mustExec(t, db, sess, "INSERT INTO cdc VALUES (1, 'ab', '5z', '6q'), (2, '5xy', 'x', 'y')")
	rowsToStr(t, db, sess, "SELECT CAST(t AS DECIMAL), CAST(b AS DECIMAL), CAST(s AS DECIMAL) FROM cdc WHERE id = 2")
	const want = "Warning|1366|Incorrect DECIMAL value: '0' for column '' at row -1;" +
		"Warning|1366|Incorrect DECIMAL value: '0' for column '' at row -1;" +
		"Warning|1292|Truncated incorrect DECIMAL value: '5xy'"
	if got := rowsToStr(t, db, sess, "SHOW WARNINGS"); got != want {
		t.Errorf("column DECIMAL casts warned %q, want %q", got, want)
	}
	mustExec(t, db, sess, "UPDATE cdc SET id = id + 10 WHERE CAST(t AS DOUBLE) = 0")
	mustExec(t, db, sess, "UPDATE cdc SET id = id + 20 WHERE CAST(s AS DOUBLE) = 0")
	mustExec(t, db, sess, "UPDATE cdc SET id = id + 40 WHERE id = 21 AND CAST(b AS DECIMAL) = 6")
	if _, err := db.Exec(sess, "UPDATE cdc SET id = 0 WHERE CAST(t AS DECIMAL) = 0"); err == nil || err.Error() != "Incorrect DECIMAL value: '0' for column '' at row -1" {
		t.Errorf("strict UPDATE over a TEXT 'x' cast AS DECIMAL: %v", err)
	}
	if got, want := rowsToStr(t, db, sess, "SELECT id FROM cdc ORDER BY id"), "12;61"; got != want {
		t.Errorf("ids = %s, want %s", got, want)
	}
}

// MySQL's functions and operators read no argument after a NULL one that
// ends their evaluation (CONCAT, LPAD, DATE_FORMAT, FIELD, BETWEEN, LIKE,
// bit operators, ...), so a later argument raises no warning, nor a
// strict data change's error; every argument was evaluated first. Others
// (ROUND, REPEAT, IN lists, DIV, +) read them all.
func TestNullArgumentEndsEvaluation(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE nz (id INT PRIMARY KEY, n INT, s VARCHAR(10), x VARCHAR(10))")
	mustExec(t, db, sess, "INSERT INTO nz VALUES (1, NULL, NULL, '5z'), (2, 4, 'b', '7')")
	c := "CAST(x AS SIGNED)"
	for _, e := range []string{
		"CONCAT(s, " + c + ")", "CONCAT('a', s, " + c + ")", "REPLACE('a', s, " + c + ")",
		"LPAD(s, 2, " + c + ")", "SUBSTRING_INDEX(s, " + c + ", 1)", "LOCATE('a', s, " + c + ")",
		"DATE_FORMAT(s, " + c + ")", "TIMESTAMPDIFF(DAY, s, " + c + ")", "LEFT(s, " + c + ")",
		"FIELD(s, " + c + ")", "NULLIF(s, " + c + ")", "MAKETIME(1, n, " + c + ")",
		"n BETWEEN " + c + " AND 9", "s LIKE " + c, "s LIKE 'a' ESCAPE " + c,
		"n & " + c, "n << " + c, "n XOR " + c, "s + INTERVAL " + c + " DAY",
		"GREATEST(s, " + c + ")", "LEAST(n, 1, " + c + ")",
	} {
		rowsToStr(t, db, sess, "SELECT "+e+" FROM nz WHERE id = 1")
		if got := rowsToStr(t, db, sess, "SHOW WARNINGS"); got != "" {
			t.Errorf("%s over NULL warned %q", e, got)
		}
	}
	for _, e := range []string{"ROUND(n, " + c + ")", "LOCATE(s, " + c + ")", "n IN (" + c + ", id)", "n DIV " + c, "n + " + c} {
		rowsToStr(t, db, sess, "SELECT "+e+" FROM nz WHERE id = 1")
		if got := rowsToStr(t, db, sess, "SHOW WARNINGS"); got != "Warning|1292|Truncated incorrect INTEGER value: '5z'" {
			t.Errorf("%s over NULL warned %q, want the 1292", e, got)
		}
	}
	if got, want := rowsToStr(t, db, sess, "SELECT FIELD(s, "+c+") FROM nz WHERE id = 1"), "0"; got != want {
		t.Errorf("FIELD(NULL, ...) = %s, want %s", got, want)
	}
	mustExec(t, db, sess, "UPDATE nz SET s = CONCAT(s, "+c+") WHERE id = 1")
	mustExec(t, db, sess, "UPDATE nz SET x = 'q' WHERE n BETWEEN "+c+" AND 9 OR s LIKE "+c)
	mustExec(t, db, sess, "DELETE FROM nz WHERE (n & "+c+") = 1 OR LPAD(s, 3, "+c+") = 'zz'")
	if _, err := db.Exec(sess, "UPDATE nz SET s = CONCAT('a', "+c+") WHERE id = 1"); err == nil || err.Error() != "Truncated incorrect INTEGER value: '5z'" {
		t.Errorf("strict UPDATE of CONCAT('a', CAST('5z' AS SIGNED)): %v", err)
	}
	if got, want := rowsToStr(t, db, sess, "SELECT id, n, s, x FROM nz ORDER BY id"), "1|NULL|NULL|5z;2|4|b|7"; got != want {
		t.Errorf("rows = %s, want %s", got, want)
	}
}

// A delimited date-time string with junk after it is read up to the junk
// with MySQL's 1292 ("Truncated incorrect date value", datetime when the
// part read has a time, time for TIME functions), the error of a strict
// data change; DATE_ADD types its result by the part read. A time zone
// offset is no junk, and UNIX_TIMESTAMP('x') is 0 with "Incorrect datetime
// value". The functions were silent. Values are MySQL 8.4's.
func TestTruncatedDateArgumentsWarn(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	for sql, want := range map[string]string{
		"SELECT YEAR('2024-01-01x'), DATE('2024-01-01 10:00x')": "2024|2024-01-01;" +
			"Warning|1292|Truncated incorrect date value: '2024-01-01x';Warning|1292|Truncated incorrect datetime value: '2024-01-01 10:00x'",
		"SELECT DATE_ADD('2024-01-01x', INTERVAL 1 DAY)":                                       "2024-01-02;Warning|1292|Truncated incorrect date value: '2024-01-01x'",
		"SELECT DATE_ADD('2024-01-02 junk', INTERVAL 1 HOUR)":                                  "2024-01-02 01:00:00;Warning|1292|Truncated incorrect date value: '2024-01-02 junk'",
		"SELECT MONTH('2024-01-01T10:00:00Z')":                                                 "1;Warning|1292|Truncated incorrect datetime value: '2024-01-01T10:00:00Z'",
		"SELECT HOUR('2024-01-01 10:00x')":                                                     "10;Warning|1292|Truncated incorrect time value: '2024-01-01 10:00x'",
		"SELECT UNIX_TIMESTAMP('x')":                                                           "0;Warning|1292|Incorrect datetime value: 'x'",
		"SELECT YEAR('2024-01-01 10:00:00+01:00'), YEAR('2024-01-01 10'), DATE('2024-01-01 ')": "2024|2024|2024-01-01",
	} {
		got := rowsToStr(t, db, sess, sql)
		if w := rowsToStr(t, db, sess, "SHOW WARNINGS"); w != "" {
			got += ";" + w
		}
		if got != want {
			t.Errorf("%s = %q, want %q", sql, got, want)
		}
	}
	mustExec(t, db, sess, "CREATE TABLE dw (d DATE)")
	if _, err := db.Exec(sess, "INSERT INTO dw VALUES (DATE('2024-01-01x'))"); err == nil || err.Error() != "Truncated incorrect date value: '2024-01-01x'" {
		t.Errorf("strict INSERT of DATE('2024-01-01x'): %v", err)
	}
}
