package engine

import "testing"

// MySQL 8.4's answers for shapes a random differential run found.
func dfuzzSemanticsDB(t *testing.T) (*DB, func(q, want string)) {
	t.Helper()
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE t1 (id INT PRIMARY KEY, a INT, b DECIMAL(8,2), s VARCHAR(20), d DATETIME, j JSON, dd DATE, t3 DATETIME(3), KEY kd (d))",
		`INSERT INTO t1 VALUES (1, 1, 1.5, 'abc', '2024-01-31', '{"k":1,"a":[1,2]}', '2024-01-31', '2024-01-31 10:00:00.123'),
			(2, 2, NULL, 'x', NULL, NULL, NULL, NULL),
			(3, NULL, -3, '', '2024-02-29 10:00:00', '[1]', '2024-02-29', '2024-02-29 10:00:00'),
			(4, 2, 0.25, 'Abc', '2023-12-31 23:59:59', '{"k":"v"}', '2023-12-31', '2023-12-31 23:59:59')`)
	return db, func(q, want string) {
		t.Helper()
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s\n got %q\nwant %q", q, got, want)
		}
	}
}

// A DATE/DATETIME column BETWEEN bounds none of which converts to the
// column's type (a number naming no date, 0, another column) compares as
// doubles; one converting bound makes the comparison temporal, the
// others the zero date.
func TestBetweenDateColumnWithoutDateBounds(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT id, d BETWEEN b AND 9223372036854775807, d BETWEEN 0 AND 99999999999999, d BETWEEN 20230101 AND 99999999999999, d BETWEEN 1 AND 'zzz', d BETWEEN 'abc' AND 99999999999999, d BETWEEN dd AND 99999999999999 FROM t1 WHERE id IN (1, 3) ORDER BY id",
		"1,true,true,false,false,true,true 3,true,true,false,false,true,true")
	check("SELECT id, d BETWEEN a AND 9223372036854775807, d BETWEEN '2023-01-01' AND 20250101, d BETWEEN 1.5 AND 20250101, d BETWEEN 1.5 AND 1e20 FROM t1 ORDER BY id",
		"1,true,true,true,true 2,<nil>,<nil>,<nil>,<nil> 3,<nil>,true,true,true 4,true,true,true,true")
	// The index path reads the same rows.
	check("SELECT id FROM t1 WHERE d BETWEEN 0 AND 99999999999999 ORDER BY id", "1 3 4")
	check("SELECT id FROM t1 WHERE d BETWEEN 20240101 AND 99999999999999 ORDER BY id", "")
}

// GREATEST with a date argument and another that is no date compares the
// dates (the other is the zero date) and writes the greatest with the
// function's digits: six for a string or DOUBLE, a DECIMAL's scale, a hex
// literal none; LEAST compares the texts.
func TestGreatestDateWithNoDateArgument(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT GREATEST(d, s), GREATEST(d, 'abc'), GREATEST(d, b), GREATEST(d, 5), GREATEST(0x41, d), LEAST(d, s), LEAST(d, '1abc') FROM t1 WHERE id = 1",
		"2024-01-31 00:00:00.000000,2024-01-31 00:00:00.000000,2024-01-31 00:00:00.00,2024-01-31 00:00:00,2024-01-31 00:00:00,2024-01-31 00:00:00,1abc")
	check("SELECT GREATEST(dd, 'abc'), GREATEST(t3, 5), GREATEST(t3, b), GREATEST(t3, 'abc') FROM t1 WHERE id = 1",
		"2024-01-31,2024-01-31 10:00:00.123,2024-01-31 10:00:00.123,2024-01-31 10:00:00.123000")
	check("SELECT id FROM t1 WHERE NOT GREATEST(0x41, d) ORDER BY id", "")
}

// GREATEST/LEAST with a JSON argument compare texts, the JSON one as its
// JSON text; HEX reads a JSON extraction's text; an IN list holding a
// JSON column compares every item as JSON (TRUE is JSON true).
func TestJSONArgumentsCompareAsJSONText(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check(`SELECT id, GREATEST(1, j->'$.k'), GREATEST(0, j->'$.k'), LEAST(5, j->'$.k'), GREATEST(j->'$.k', -a), GREATEST(EXISTS (SELECT 1), j->'$.k') FROM t1 WHERE id IN (1, 4) ORDER BY id`,
		`1,1,1,1,1,1 4,1,0,"v",-2,1`)
	check(`SELECT GREATEST(2, JSON_EXTRACT('{"k":10}', '$.k')), LEAST('a', JSON_EXTRACT('{"k":"b"}', '$.k'))`, `2,"b"`)
	check(`SELECT HEX(j->'$.k'), HEX(JSON_EXTRACT(j, '$.k')) FROM t1 WHERE id = 1`, "31,31")
	check(`SELECT id, 1 IN (j, TRUE), 1 IN (j, 1), 1 NOT IN (j, TRUE) FROM t1 ORDER BY id`,
		"1,false,true,true 2,<nil>,true,<nil> 3,false,true,true 4,false,true,true")
}

// SUM and AVG read a DATE/DATETIME/TIME expression as its number, as they
// read such a column: SUM(DATE(d)) adds YYYYMMDD values (it read years).
func TestNumericAggregatesOfTemporalExpressions(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT SUM(DATE(d)), SUM(d + INTERVAL 1 DAY), SUM(CAST(d AS DATE)), SUM(TIME(d)), SUM(GREATEST(d, 'abc')), SUM(COALESCE(d, d)), SUM(IFNULL(d, d)), SUM(IFNULL(d, '2000-01-01')) FROM t1",
		"60711591,60720603335959,60711591,335959,60711591335959,60711591335959,60711591335959,8071")
	check("SELECT AVG(DATE(d)) FROM t1", "2.0237197e+07")
}
