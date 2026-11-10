package integration

import "testing"

// MySQL reads a number compared with a DATE, DATETIME or TIMESTAMP column
// as a date (d = 20240131 is d = '2024-01-31'); the engine compared the
// column's text with the number and found nothing, also through an index.
func TestTemporalColumnComparedWithNumber(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, d DATE, dt DATETIME, KEY kd (d))")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1, '2024-01-31', '2024-01-31 10:00:00'), (2, '2023-05-01', '2023-05-01 00:00:00')")
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"compare", "SELECT d = 20240131, d >= 20240101, dt > 20240131, dt = 20240131100000, 20240131 = d FROM t WHERE id = 1", "true|true|true|true|true"},
		{"between", "SELECT d BETWEEN 20240101 AND 20240201, dt BETWEEN 20240101 AND '2024-02-01' FROM t WHERE id = 1", "true|true"},
		{"in", "SELECT d IN (20240131), d IN (20240131, 1), dt IN (20240131) FROM t WHERE id = 1", "true|false|false"},
		{"no date", "SELECT d = 5, d > 5 FROM t WHERE id = 1", "false|true"},
		{"index lookup", "SELECT id FROM t WHERE d = 20240131", "1"},
		{"index in", "SELECT id FROM t WHERE d IN (20240131, 20230501) ORDER BY id", "1;2"},
		{"range", "SELECT id FROM t WHERE dt >= 20240101 AND dt < 20240201", "1"},
	})
}

// ROUND reads a string as a DOUBLE (half to even), and BETWEEN compares
// strings as numbers when an operand is a number, as MySQL does.
func TestStringRoundAndMixedBetween(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"round", "SELECT ROUND('2.5'), ROUND('-2.5'), ROUND('2.45', 1), ROUND('abc'), ROUND('7')", "2|-2|2.4|0|7"},
		{"between", "SELECT '' BETWEEN 'abc' AND 1e3, '2024-02-29 10:00:00' BETWEEN 1 AND 'abc', 'abc' BETWEEN 'a' AND 'b'", "true|false|true"},
	})
}
