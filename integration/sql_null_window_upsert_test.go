package integration

import (
	"fmt"
	"strings"
	"testing"
)

// Regressions for silent wrong results found by differential testing against
// sqlite (security-report/ROUND-3.md, Q1–Q4 and Q9).
func TestSQLSilentWrongResultRegressions(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE a (id INT PRIMARY KEY, x INT, y INT)`)
	mustExec(t, db, ctx, `INSERT INTO a VALUES (1, 5, NULL), (2, NULL, 1), (3, 5, 2)`)
	mustExec(t, db, ctx, `CREATE TABLE b (id INT PRIMARY KEY, x INT)`)
	mustExec(t, db, ctx, `CREATE TABLE e (id INT PRIMARY KEY, dept TEXT, sal INT)`)
	mustExec(t, db, ctx, `INSERT INTO e VALUES (1,'a',100),(2,'a',200),(3,'b',50),(4,'c',300)`)

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		// Q1: x NOT IN (empty set) is TRUE even for NULL x; IN is FALSE.
		{"not in empty subquery", `SELECT id FROM a WHERE x NOT IN (SELECT x FROM b) ORDER BY id`, "1;2;3"},
		{"in empty subquery", `SELECT COUNT(*) FROM a WHERE x IN (SELECT x FROM b)`, "0"},
		// Q2: BETWEEN is (v >= lo AND v <= hi) under three-valued logic.
		{"between null low bound", `SELECT id FROM a WHERE NOT (x BETWEEN y AND 3) ORDER BY id`, "1;3"},
		{"between decided by other bound", `SELECT COUNT(*) FROM a WHERE 5 BETWEEN NULL AND 3`, "0"},
		{"not between decided", `SELECT COUNT(*) FROM a WHERE NOT (5 BETWEEN NULL AND 3)`, "3"},
		{"between undecided stays null", `SELECT COUNT(*) FROM a WHERE NOT (2 BETWEEN NULL AND 3)`, "0"},
		// Q3: window functions over grouped rows read the group's aggregate.
		{"rank over aggregate", `SELECT dept, SUM(sal), RANK() OVER (ORDER BY SUM(sal) DESC) FROM e GROUP BY dept ORDER BY dept`, "a|300|1;b|50|3;c|300|1"},
		{"rank over hidden aggregate", `SELECT dept, RANK() OVER (ORDER BY SUM(sal) DESC) FROM e GROUP BY dept ORDER BY dept`, "a|1;b|3;c|1"},
		{"sum of count over all", `SELECT dept, COUNT(*), SUM(COUNT(*)) OVER () FROM e GROUP BY dept ORDER BY dept`, "a|2|4;b|1|4;c|1|4"},
	})

	// Q9: a multi-column IN subquery is an error, not a silent first-column match.
	if got := rowsToStr(t, db, ctx, `SELECT id FROM a WHERE x IN (SELECT id, sal FROM e)`); !strings.HasPrefix(got, "ERR:") {
		t.Errorf("multi-column IN subquery returned %q, want an error", got)
	}
	// An unknown column in the SELECT list is an error. It used to be dropped
	// from the projection, so a typo silently changed the result shape and an
	// IN subquery compared against the wrong column.
	for _, sql := range []string{
		`SELECT id, nosuch FROM a`,
		`SELECT a.nosuch FROM a`,
		`SELECT id FROM a WHERE x IN (SELECT nosuch FROM e)`,
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s returned %q, want a column-not-found error", sql, got)
		}
	}
}

// Q4: EXCLUDED.col in ON CONFLICT DO UPDATE names the proposed row. It used
// to bind to the target table and read the existing row.
func TestOnConflictExcludedReadsProposedRow(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE u (id INT PRIMARY KEY, v INT, w INT)`)
	mustExec(t, db, ctx, `INSERT INTO u VALUES (1, 15, 0)`)
	mustExec(t, db, ctx, `INSERT INTO u VALUES (1, 1, 7) ON CONFLICT (id) DO UPDATE SET v = excluded.v + 50, w = EXCLUDED.w`)
	if got := rowsToStr(t, db, ctx, `SELECT id, v, w FROM u`); got != "1|51|7" {
		t.Errorf("after upsert got %q, want 1|51|7", got)
	}
}

// Q8: invalid ORDER BY / GROUP BY references and aggregate arities used to be
// accepted silently — ORDER BY 5 or ORDER BY typo was ignored (the requested
// order was lost), GROUP BY 5 grouped by the constant and collapsed every row
// into one, and SUM(x, 1) summed x. They are errors now; valid positional and
// alias references keep working.
func TestInvalidSelectReferencesAreRejected(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE a (id INT PRIMARY KEY, x INT, g TEXT)`)
	mustExec(t, db, ctx, `INSERT INTO a VALUES (1, 3, 'p'), (2, 1, 'q'), (3, 2, 'p')`)

	for _, sql := range []string{
		`SELECT id FROM a ORDER BY nosuch`,
		`SELECT id FROM a ORDER BY 5`,
		`SELECT id FROM a ORDER BY 0`,
		`SELECT g, COUNT(*) FROM a GROUP BY 5`,
		`SELECT g, COUNT(*) FROM a GROUP BY g ORDER BY nosuch`,
		`SELECT SUM(x, 1) FROM a`,
		`SELECT COUNT(x, 1) FROM a`,
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s returned %q, want an error", sql, got)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"order by position", `SELECT id FROM a ORDER BY 1 DESC`, "3;2;1"},
		{"order by alias", `SELECT id AS k FROM a ORDER BY k DESC`, "3;2;1"},
		{"order by unselected column", `SELECT id FROM a ORDER BY x`, "2;3;1"},
		{"star with positions", `SELECT * FROM a ORDER BY 3, 1`, "1|3|p;3|2|p;2|1|q"},
		{"group by position", `SELECT g, COUNT(*) FROM a GROUP BY 1 ORDER BY 1`, "p|2;q|1"},
		{"count distinct pair", `SELECT COUNT(DISTINCT g, x) FROM a`, "3"},
	})
}

// Q6/Q7: numeric column types were not enforced. An INTEGER column accepted
// 'notanumber', kept 3.9 as 3.9, and stored the float 9.223372036854776e18
// after UPDATE i = i + 1 overflowed BIGINT. Writes now follow MySQL strict
// mode: numeric values are coerced (fractions rounded for INTEGER), and
// non-numeric or out-of-range values are errors.
func TestNumericColumnTypesAreEnforced(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE n (id INT PRIMARY KEY, i INTEGER, p REAL)`)
	mustExec(t, db, ctx, `INSERT INTO n VALUES (1, 9223372036854775807, 0.1)`)

	for _, sql := range []string{
		`UPDATE n SET i = i + 1 WHERE id = 1`,
		`INSERT INTO n VALUES (2, 'notanumber', 0.2)`,
		`INSERT INTO n VALUES (3, 1, 'abc')`,
		`INSERT INTO n VALUES (4, 1e30, 0.2)`,
	} {
		if _, err := db.Exec(ctx, sql); err == nil {
			t.Errorf("%s succeeded, want a type error", sql)
		}
	}
	mustExec(t, db, ctx, `INSERT INTO n VALUES (5, 3.9, '1.5')`)
	mustExec(t, db, ctx, `INSERT INTO n VALUES (6, '42', 2)`)
	if got := rowsToStr(t, db, ctx, `SELECT id, i FROM n ORDER BY id`); got != "1|9223372036854775807;5|4;6|42" {
		t.Errorf("stored integers = %q", got)
	}
	if got := rowsToStr(t, db, ctx, `SELECT p FROM n WHERE id = 5`); got != "1.5" {
		t.Errorf("stored real = %q, want 1.5", got)
	}
}

// Q5: an unqualified column present in more than one joined table used to
// bind silently to one of them (SELECT x FROM a JOIN b returned a.x, WHERE x
// filtered on it). It is now an "ambiguous column" error, as in MySQL/SQLite.
func TestAmbiguousJoinColumnsAreRejected(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE a (id INT PRIMARY KEY, x INT)`)
	mustExec(t, db, ctx, `CREATE TABLE b (id INT PRIMARY KEY, x INT, y INT)`)
	mustExec(t, db, ctx, `INSERT INTO a VALUES (1, 10), (2, 20)`)
	mustExec(t, db, ctx, `INSERT INTO b VALUES (1, 100, 7), (3, 300, 9)`)

	for _, sql := range []string{
		`SELECT id FROM a, b`,
		`SELECT x FROM a JOIN b ON a.id = b.id`,
		`SELECT a.id FROM a JOIN b ON a.id = b.id WHERE x = 10`,
		`SELECT a.id FROM a JOIN b ON a.id = b.id ORDER BY x`,
		`SELECT x FROM (SELECT id, x FROM a) d JOIN b ON d.id = b.id`,
		`SELECT y FROM a JOIN (SELECT id, x AS y FROM b) d ON a.id = d.id JOIN b ON b.id = a.id`,
		`WITH c AS (SELECT id, x FROM a) SELECT x FROM c JOIN b ON c.id = b.id`,
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, "ambiguous") {
			t.Errorf("%s returned %q, want an ambiguous column error", sql, got)
		}
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"column of one table", `SELECT y FROM a JOIN b ON a.id = b.id`, "7"},
		{"qualified", `SELECT a.x, b.x FROM a JOIN b ON a.id = b.id`, "10|100"},
		{"using column", `SELECT id FROM a JOIN b USING (id)`, "1"},
		{"alias in order by", `SELECT a.x AS x FROM a JOIN b ON a.id = b.id ORDER BY x`, "10"},
		{"derived table qualified", `SELECT d.x, b.x FROM (SELECT id, x FROM a) d JOIN b ON d.id = b.id`, "10|100"},
		{"derived table own column", `SELECT y FROM (SELECT id, x FROM a) d JOIN b ON d.id = b.id`, "7"},
	})
}

// Q10: DATE/DATETIME/TIME ignored their modifiers (DATE('2024-01-31',
// '+1 month') returned the input) and CAST(... AS DATE) did not normalize
// '2024-1-2', so cast dates compared as strings. Results match SQLite.
func TestDateModifiersAndCasts(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"plus month overflows like sqlite", `SELECT DATE('2024-01-31', '+1 month')`, "2024-03-02"},
		{"chained modifiers", `SELECT DATE('2024-03-15', 'start of month', '-1 day')`, "2024-02-29"},
		{"leap day plus year", `SELECT DATE('2024-02-29', '+1 year')`, "2025-03-01"},
		{"datetime hours", `SELECT DATETIME('2024-01-01 10:00:00', '+2 hours')`, "2024-01-01 12:00:00"},
		{"time minutes", `SELECT TIME('2024-01-01 07:08:09', '+30 minutes')`, "07:38:09"},
		{"cast normalizes", `SELECT CAST('2024-1-2' AS DATE)`, "2024-01-02"},
		{"cast dates compare as dates", `SELECT COUNT(*) FROM (SELECT 1 AS one) AS d WHERE CAST('2024-01-15' AS DATE) < CAST('2024-1-2' AS DATE)`, "0"},
		{"invalid cast is null", `SELECT CAST('garbage' AS DATE)`, "NULL"},
	})
	if got := rowsToStr(t, db, ctx, `SELECT DATE('2024-01-01', '+1 fortnight')`); !strings.HasPrefix(got, "ERR:") {
		t.Errorf("unknown date modifier returned %q, want an error", got)
	}
}

// TestDateFunctionsRejectInvalidDates: DATE/DATETIME/TIME returned a value
// that was not a date unchanged (DATE('2024-13-01') = '2024-13-01'), and
// the unixepoch/utc/localtime/weekday modifiers and JULIANDAY were missing.
func TestDateFunctionsRejectInvalidDates(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"garbage", `SELECT DATE('bogus')`, "NULL"},
		{"month 13", `SELECT DATE('2024-13-01')`, "NULL"},
		{"day 30 of february", `SELECT DATETIME('2024-02-30 10:00:00')`, "NULL"},
		{"unixepoch", `SELECT DATE(1710460800, 'unixepoch')`, "2024-03-15"},
		{"weekday moves forward", `SELECT DATE('2024-03-15', 'weekday 0')`, "2024-03-17"},
		{"weekday keeps the day", `SELECT DATE('2024-03-17', 'weekday 0')`, "2024-03-17"},
		{"julianday difference", `SELECT JULIANDAY('2024-03-15') - JULIANDAY('2024-01-01')`, "74"},
		{"julianday epoch", `SELECT JULIANDAY('1970-01-02 12:00:00') - 2440587`, "2"},
	})
}

// Q11: UNION ... ORDER BY sorted NULL as the smallest value (first in ASC)
// while a plain ORDER BY puts NULLs last in ASC and first in DESC. Set
// operations now follow the same rule (since then MySQL's: NULLs first in
// ASC, last in DESC), honor NULLS FIRST/LAST, and reject an ORDER BY term
// that names no result column instead of skipping it.
func TestSetOperationNullOrdering(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE a (id INT PRIMARY KEY, x INT)`)
	mustExec(t, db, ctx, `INSERT INTO a VALUES (1, 2), (2, NULL), (3, 1)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"plain asc", `SELECT x FROM a ORDER BY x`, "NULL;1;2"},
		{"union asc", `SELECT x FROM a UNION SELECT 5 ORDER BY 1`, "NULL;1;2;5"},
		{"union desc", `SELECT x FROM a UNION ALL SELECT 5 ORDER BY 1 DESC`, "5;2;1;NULL"},
		{"union nulls first", `SELECT x FROM a UNION SELECT 5 ORDER BY 1 NULLS FIRST`, "NULL;1;2;5"},
	})
	for _, sql := range []string{
		`SELECT x FROM a UNION SELECT 5 ORDER BY nosuch`,
		`SELECT x FROM a UNION SELECT 5 ORDER BY 3`,
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s returned %q, want an error", sql, got)
		}
	}
}

// TestIntegerNegationAndAbsKeepPrecision: ABS went through float64, so
// ABS(-9223372036854775807) lost its low digits, and negating MinInt64
// wrapped to MinInt64 instead of overflowing to a float.
func TestIntegerNegationAndAbsKeepPrecision(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE big (a INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO big VALUES (-9223372036854775807)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"abs literal", `SELECT ABS(-9223372036854775807)`, "9223372036854775807"},
		{"abs column", `SELECT ABS(a) FROM big`, "9223372036854775807"},
		{"negate column", `SELECT -a FROM big`, "9223372036854775807"},
		{"abs small", `SELECT ABS(-5), ABS(-2.5)`, "5|2.5"},
		{"negate min int", `SELECT -(-9223372036854775808) > 0`, "true"},
	})
}

// TestUpsertDoUpdateWhere: ON CONFLICT ... DO UPDATE SET ... WHERE was a
// parse error. The condition sees the existing row (k.v, bare names) and
// the proposed one (excluded.v); when it is false the row is skipped.
func TestUpsertDoUpdateWhere(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	for _, s := range []string{
		`CREATE TABLE k (id INTEGER PRIMARY KEY, code TEXT UNIQUE, n INTEGER, v INTEGER)`,
		`INSERT INTO k VALUES (1, 'a', 1, 10), (2, 'b', 2, 20), (3, 'c', 3, 30)`,
		`INSERT INTO k VALUES (1, 'z', 5, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE k.v < 15`,
		`INSERT INTO k VALUES (2, 'y', 5, 99) ON CONFLICT (id) DO UPDATE SET v = excluded.v WHERE k.v < 15`,
		`INSERT INTO k VALUES (9, 'c', 5, 77) ON CONFLICT (code) DO UPDATE SET v = excluded.v + k.v WHERE excluded.n > k.n`,
		`INSERT INTO k VALUES (8, 'b', 1, 77) ON CONFLICT (code) DO UPDATE SET v = 0 WHERE excluded.n > k.n`,
		`INSERT INTO k VALUES (4, 'd', 4, 40), (3, 'q', 0, 1) ON CONFLICT (id) DO UPDATE SET n = n + 100 WHERE v > 0`,
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"rows", `SELECT id, code, n, v FROM k ORDER BY id`, "1|a|1|99;2|b|2|20;3|c|103|107;4|d|4|40"},
	})
}

// TestNamedWindows: WINDOW w AS (...) with OVER w, several named windows,
// and OVER (w frame) extending one were parse errors.
func TestNamedWindows(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE e (id INTEGER PRIMARY KEY, dept TEXT, sal INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO e VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5), (4, 'b', 15), (5, 'b', 25)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"one window used twice",
			`SELECT id, SUM(sal) OVER w, ROW_NUMBER() OVER w FROM e WINDOW w AS (PARTITION BY dept ORDER BY id) ORDER BY id`,
			"1|10|1;2|30|2;3|5|1;4|20|2;5|45|3"},
		{"two windows",
			`SELECT id, SUM(sal) OVER w1, MAX(sal) OVER w2 FROM e WINDOW w1 AS (ORDER BY id), w2 AS (PARTITION BY dept) ORDER BY id`,
			"1|10|20;2|30|20;3|35|25;4|50|25;5|75|25"},
		{"extended with a frame",
			`SELECT id, SUM(sal) OVER (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM e WINDOW w AS (PARTITION BY dept ORDER BY id) ORDER BY id`,
			"1|10;2|30;3|5;4|20;5|40"},
		{"after WHERE",
			`SELECT id, RANK() OVER w FROM e WHERE sal > 5 WINDOW w AS (ORDER BY sal DESC) ORDER BY id`,
			"1|4;2|2;4|3;5|1"},
		{"after GROUP BY",
			`SELECT dept, SUM(SUM(sal)) OVER w FROM e GROUP BY dept WINDOW w AS (ORDER BY dept) ORDER BY dept`,
			"a|30;b|75"},
		{"in a derived table",
			`SELECT x.id, x.r FROM (SELECT id, ROW_NUMBER() OVER w AS r FROM e WINDOW w AS (ORDER BY sal)) x ORDER BY x.id`,
			"1|2;2|4;3|1;4|3;5|5"},
	})
}

// TestRowValueComparisons: row values ((a, b) > (x, y), used for keyset
// pagination, and (a, b) IN ((..), (..))) were parse errors.
func TestRowValueComparisons(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE p (id INTEGER PRIMARY KEY, t INTEGER, n INTEGER)`)
	mustExec(t, db, ctx, `INSERT INTO p VALUES (1, 5, 1), (2, 5, NULL), (3, 6, 2), (4, 7, 3)`)
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"keyset page", `SELECT id FROM p WHERE (t, id) > (5, 1) ORDER BY t, id LIMIT 2`, "2;3"},
		{"less or equal", `SELECT id FROM p WHERE (t, id) <= (6, 3) ORDER BY id`, "1;2;3"},
		{"equal", `SELECT id FROM p WHERE (t, n) = (6, 2)`, "3"},
		{"not equal skips NULL pairs", `SELECT id FROM p WHERE (t, n) <> (5, 1) ORDER BY id`, "3;4"},
		{"in list", `SELECT id FROM p WHERE (t, n) IN ((5, 1), (7, 3)) ORDER BY id`, "1;4"},
		{"not in list", `SELECT id FROM p WHERE (t, n) NOT IN ((5, 1), (7, 3)) ORDER BY id`, "3"},
	})
	rows, err := db.Query(ctx, `SELECT id FROM p WHERE (t, id) > (?, ?) ORDER BY t, id`, 5, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		got = append(got, id)
	}
	if fmt.Sprint(got) != "[3 4]" {
		t.Errorf("placeholders: got %v, want [3 4]", got)
	}
	for _, sql := range []string{
		`SELECT id FROM p WHERE (t, id) = 1`,
		`SELECT id FROM p WHERE (t, id) = (1, 2, 3)`,
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.HasPrefix(got, "ERR:") {
			t.Errorf("%s returned %q, want an error", sql, got)
		}
	}
}

// TestUsingAndNaturalJoins: grouped and aggregate joins ignored USING and
// NATURAL (COUNT(*) FROM a JOIN b USING (k) counted every pair), an
// unqualified USING column of a RIGHT/FULL join read the left table (NULL
// for right-only rows), a chained USING compared against the previous
// table instead of the merged column, and a grouped join expression whose
// alias named a column returned that column.
func TestUsingAndNaturalJoins(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	for _, s := range []string{
		`CREATE TABLE a (id INTEGER PRIMARY KEY, k INTEGER, x INTEGER)`,
		`CREATE TABLE b (bid INTEGER PRIMARY KEY, k INTEGER, x INTEGER)`,
		`CREATE TABLE c (cid INTEGER PRIMARY KEY, k INTEGER)`,
		`INSERT INTO a VALUES (1,1,1),(2,2,2),(3,NULL,3),(4,2,9)`,
		`INSERT INTO b VALUES (5,2,2),(6,3,3),(7,NULL,NULL),(8,2,9)`,
		`INSERT INTO c VALUES (10,1),(11,3)`,
	} {
		mustExec(t, db, ctx, s)
	}
	runCases(t, db, ctx, []struct{ name, sql, want string }{
		{"count over USING", `SELECT COUNT(*) FROM a JOIN b USING (k)`, "4"},
		{"full join merged key", `SELECT k, COUNT(*) FROM a FULL JOIN b USING (k) GROUP BY k ORDER BY k`, "NULL|2;1|1;2|4;3|1"},
		{"right join merged key", `SELECT k, a.id, b.bid FROM a RIGHT JOIN b USING (k) ORDER BY b.bid, a.id`, "2|2|5;2|4|5;3|NULL|6;NULL|NULL|7;2|2|8;2|4|8"},
		{"natural", `SELECT a.id, b.bid FROM a NATURAL JOIN b ORDER BY a.id`, "2|5;4|8"},
		{"chained USING", `SELECT a.id, c.cid FROM a LEFT JOIN b USING (k) JOIN c USING (k) ORDER BY a.id`, "1|10"},
		{"alias naming a column", `SELECT a.id + 10 AS id, COUNT(*) FROM a JOIN b ON a.k = b.k GROUP BY a.id + 10 ORDER BY 1`, "12|2;14|2"},
		// SELECT * shows a USING column once, first (it listed both).
		{"star over USING", `SELECT * FROM a JOIN b USING (k) ORDER BY a.id, b.bid`, "2|2|2|5|2;2|2|2|8|9;2|4|9|5|2;2|4|9|8|9"},
		{"star over NATURAL", `SELECT * FROM a NATURAL JOIN b ORDER BY a.id`, "2|2|2|5;2|9|4|8"},
	})
	rows, err := db.Query(ctx, `SELECT * FROM a FULL JOIN b USING (k)`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if got := strings.Join(rows.Columns(), ","); got != "k,id,x,bid,x" {
		t.Errorf("SELECT * columns = %s, want k,id,x,bid,x", got)
	}
}
