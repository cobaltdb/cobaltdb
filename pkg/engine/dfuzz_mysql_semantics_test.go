package engine

import (
	"context"
	"strings"
	"testing"
)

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
		"60711591,60720603335959,60711591,335959,6.0711591335959e+13,60711591335959,60711591335959,8071")
	check("SELECT AVG(DATE(d)) FROM t1", "2.0237197e+07")
}

// A DATE/DATETIME value compared with JSON is a JSON date-time, which
// sorts after every document: d >= j holds for objects and arrays.
func TestTemporalComparedWithJSON(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check(`SELECT id, d >= j, d < j, d = j, NULL >= d OR d >= j, CAST(d AS DATE) > j, d > JSON_ARRAY(1), d > CAST('true' AS JSON) FROM t1 ORDER BY id`,
		"1,true,false,false,true,true,true,true 2,<nil>,<nil>,<nil>,<nil>,<nil>,<nil>,<nil> 3,true,false,false,true,true,true,true 4,true,false,false,true,true,true,true")
}

// A TIME compared with a DATE/DATETIME (or beside one in GREATEST/LEAST)
// is the date-time it is on the statement's day; the texts were compared.
func TestTimeBesideDateIsTodaysDatetime(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check(`SELECT id, DATE(d) < TIME(d), d < TIME(d), d > CAST('10:00' AS TIME), TIME(d) = d, CAST(TIME(d) AS TIME) > DATE(d), TIME(d) > '09:00' FROM t1 ORDER BY id`,
		"1,true,true,false,false,true,false 2,<nil>,<nil>,<nil>,<nil>,<nil>,<nil> 3,true,true,false,false,true,true 4,true,true,false,false,true,true")
	check(`SELECT LEAST(DATE(d), TIME(d)), GREATEST(DATE(d), TIME(d)) = CONCAT(CURDATE(), ' 10:00:00') FROM t1 WHERE id = 3`,
		"2024-02-29 00:00:00,true")
}

// A binary string compared with JSON is an opaque JSON value, ranked after
// every other type: 0x41 >= j holds.
func TestBinaryStringComparedWithJSON(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check(`SELECT id, j >= 0x41, 0x41 >= j, j = 0x41, CAST('a' AS BINARY) >= j, _binary'a' > j FROM t1 ORDER BY id`,
		"1,false,true,false,true,true 2,<nil>,<nil>,<nil>,<nil>,<nil> 3,false,true,false,true,true 4,false,true,false,true,true")
}

// SUM/AVG(DISTINCT) key text values by the number they read as, and a
// DISTINCT GREATEST/LEAST/COALESCE/IFNULL argument is its text.
func TestDistinctSumsReadTextAsNumbers(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT SUM(DISTINCT CONCAT(d)), SUM(DISTINCT GREATEST('x', d)), SUM(DISTINCT COALESCE(d, d)), SUM(DISTINCT DATE(d)), SUM(DISTINCT d + INTERVAL 1 DAY) FROM t1",
		"4047,4047,4047,60711591,60720603335959")
	check("SELECT a, SUM(DISTINCT CONCAT(d)) FROM t1 GROUP BY a ORDER BY a", "<nil>,2024 1,2024 2,2023")
}

// A DATE/DATETIME column divided is a DECIMAL division of its number:
// exact digits, and 1 / d truncates to zero.
func TestTemporalColumnDivisionIsDecimal(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT d / 3, (1 / d) = 0, CASE WHEN d THEN s ELSE '' END >= 2.5 / d FROM t1 WHERE id = 1",
		"6746710333333.333333333,true,true")
	check("SELECT COUNT(*) FROM t1 WHERE -id / d", "0")
}

// -d of a temporal value is a DOUBLE, and GROUP_CONCAT writes an IF/CASE
// of exact numbers at the widest branch's scale.
func TestTemporalNegationAndGroupConcatBranchScale(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT JSON_ARRAY(-d, -DATE(d), d + 0) FROM t1 WHERE id = 1",
		"[-20240131000000.0, -20240131.0, 20240131000000]")
	check("SELECT GROUP_CONCAT(IF(a, 0, 2.5) ORDER BY id), GROUP_CONCAT(IF(a, 1, b) ORDER BY id), GROUP_CONCAT(IF(a, 'x', 2.5) ORDER BY id) FROM t1",
		"0.0,0.0,2.5,0.0,1.00,1.00,-3.00,1.00,x,x,2.5,x")
}

// Another column's text compared with a DATE/DATETIME column is read as a
// date-time, the zero date when it names none: s >= d is false for
// 'abc', and s BETWEEN d AND '9999-12-31' compares date-times too.
func TestTextColumnAgainstDateColumn(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT id, s >= d, s < d, s BETWEEN d AND '9999-12-31', NOT s BETWEEN d AND NULL FROM t1 ORDER BY id",
		"1,false,true,false,true 2,<nil>,<nil>,<nil>,<nil> 3,false,true,false,true 4,false,true,false,true")
	check("SELECT x.v, x.v >= t1.d FROM t1, (SELECT 'abc' v UNION ALL SELECT '2024-01-31' UNION ALL SELECT '20240131' UNION ALL SELECT '9') x WHERE t1.id = 1",
		"abc,false 2024-01-31,true 20240131,true 9,false")
}

// JSON embeds GREATEST of a date and a non-date with the function's own
// digits, and of dates only with six.
func TestGreatestDateJSONDigits(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT JSON_ARRAY(GREATEST(d, 0), GREATEST(d, 1.5), GREATEST(d, d)) FROM t1 WHERE id = 1",
		`["2024-01-31 00:00:00", "2024-01-31 00:00:00.0", "2024-01-31 00:00:00.000000"]`)
}

// A WHERE whose value is an exact DECIMAL or a BIGINT UNSIGNED past
// BIGINT is true when non-zero.
func TestWhereExactDecimalTruth(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT COUNT(*) FROM t1 WHERE 20240131000000 / 1.50", "4")
	check("SELECT COUNT(*) FROM t1 WHERE d / b", "3")
	check("SELECT COUNT(*) FROM t1 WHERE CAST(-1 AS UNSIGNED)", "4")
	check("SELECT COUNT(*) FROM t1 WHERE 1/3 - 1/3", "0")
}

// In an IN list compared as JSON, a DATETIME value is a JSON date-time,
// which no JSON string equals.
func TestDatetimeInJSONList(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT id, d IN (j, '2024-02-29 10:00:00'), d IN (j, d) FROM t1 ORDER BY id",
		"1,false,true 2,<nil>,<nil> 3,false,true 4,false,true")
}

// BETWEEN aggregates its three operands' collations, a binary or JSON
// column winning over a folding one, and reads JSON extractions as their
// JSON text next to text bounds.
func TestBetweenCollationAndJSONText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE bc (id INT PRIMARY KEY, s VARCHAR(20) COLLATE utf8mb4_0900_ai_ci, j JSON)",
		`INSERT INTO bc VALUES (1, 'abc', '{"k":1}'), (2, 'x', NULL), (4, 'Abc', '{"k":"v"}')`)
	check := func(q, want string) {
		t.Helper()
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s\n got %q\nwant %q", q, got, want)
		}
	}
	check("SELECT id, s BETWEEN j AND '~', s BETWEEN j AND NULL, s COLLATE utf8mb4_0900_ai_ci BETWEEN j AND '~' FROM bc ORDER BY id",
		"1,false,false,false 2,<nil>,<nil>,false 4,false,false,false")
	check(`SELECT id, j->'$.k' BETWEEN 'a' AND 'z', j->'$.k' BETWEEN '"' AND 'z', 'w' BETWEEN j->'$.k' AND 'z', j->>'$.k' BETWEEN 'a' AND 'z' FROM bc ORDER BY id`,
		"1,false,true,true,false 2,<nil>,<nil>,<nil>,<nil> 4,false,true,true,true")
}

// A temporal column next to a DECIMAL or in a division has DECIMAL
// digits, and SUM/AVG of DATE_ADD of a string read its date-time number.
func TestTemporalArithmeticScalesAndStringDateAdd(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT CONCAT(d % b), CONCAT(d / 1), CONCAT(d + 1) FROM t1 WHERE id = 1",
		"1.00,20240131000000.0000,20240131000001")
	check("SELECT AVG(DATE_ADD('2024-02-29 10:00:00', INTERVAL a HOUR)), SUM(DATE_SUB('2024-02-29', INTERVAL a DAY)), SUM(DISTINCT DATE_ADD('2024-01-01', INTERVAL a DAY)) FROM t1",
		"2.0240229116666668e+13,6.0720682e+07,2024")
}

// XOR is a truth value: JSON embeds it as true/false.
func TestXorIsATruthValue(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT JSON_ARRAY(1 XOR 0, 1 XOR NULL, s XOR 1), (1 XOR 0) + 0 FROM t1 WHERE id = 1", "[true, null, true],1")
}

// A character column IN a list with a DATE/DATETIME column compares
// date-times; a hex literal IN a list mixing numbers and strings compares
// each item by its type; CASE/IF of TRUE embed in JSON as 1.
func TestInListMixedTypesAndChoosingFunctionsInJSON(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT id, s IN (d, 0x41), s IN (d, 'x'), s IN (d), s IN (d, NULL) FROM t1 ORDER BY id",
		"1,true,true,false,<nil> 2,true,true,<nil>,<nil> 3,true,true,false,<nil> 4,true,true,false,<nil>")
	check("SELECT 0x41 IN ('2024-01-31', 0), 0x41 IN ('A', 0), 0x41 IN (65, 'x'), 0x41 IN (NULL, 0)", "false,true,true,<nil>")
	check("SELECT JSON_ARRAY(CASE WHEN b THEN TRUE ELSE 1 END, IF(a, 1 = 1, 0), TRUE, 1 = 1) FROM t1 WHERE id = 1", "[1, 1, true, true]")
}

// A string IN a list mixing numbers with a DATETIME column compares the
// column's text as a string, a number compares with its number, and
// COALESCE of JSON values is a JSON condition.
func TestInListDateColumnPairsAndJSONCoalesceCondition(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT '2024-01-31' IN (d, 1), '2024-01-31' IN (d, 'x'), '2024-01-31 00:00:00' IN (d, 1), 20240131000000 IN (d, 'x'), 20240131 IN (d, 1) FROM t1 WHERE id = 1",
		"false,true,true,true,false")
	check("SELECT id FROM t1 WHERE COALESCE(j, NULL) ORDER BY id", "1 3 4")
	check("SELECT id, COALESCE(j, NULL) IS TRUE, IFNULL(j, 0) IS TRUE FROM t1 ORDER BY id",
		"1,true,false 2,false,false 3,true,false 4,true,false")
}

// JSON embeds an IF/CASE of JSON values as JSON and a DECIMAL branch's
// value with that branch's scale.
func TestJSONOfChosenBranches(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT JSON_ARRAYAGG(CASE WHEN d THEN j ELSE NULL END) FROM t1",
		`[{"a": [1, 2], "k": 1}, null, [1], {"k": "v"}]`)
	check("SELECT JSON_ARRAYAGG(CASE WHEN id THEN b ELSE -1 END) FROM t1", "[1.50, null, -3.00, 0.25]")
	check("SELECT id, JSON_ARRAY(IF(a, 1, 2.50)), JSON_ARRAY(IF(a, 0, 2.5)) FROM t1 ORDER BY id",
		"1,[1],[0] 2,[1],[0] 3,[2.50],[2.5] 4,[1],[0]")
}

// GREATEST/LEAST of a DATETIME column and a number are a string, read
// in number contexts as the chosen date's DOUBLE (0 for a non-date).
func TestMixedTemporalExtremeNumbers(t *testing.T) {
	_, check := dfuzzSemanticsDB(t)
	check("SELECT id, GREATEST(2.5, d), GREATEST(2.5, d) IN (2024, 1), GREATEST(2.5, d) IN (20240131000000, 'x'), GREATEST(2.5, d) BETWEEN 1 AND '2024-01-31', GREATEST(2.5, d) BETWEEN '2' AND '3', LEAST(2.5, d) BETWEEN 0 AND 1 FROM t1 WHERE id IN (1, 4) ORDER BY id",
		"1,2024-01-31 00:00:00.0,false,true,false,true,true 4,2023-12-31 23:59:59.0,false,false,false,true,true")
	check("SELECT CAST(GREATEST(2.5, d) + 0 AS CHAR), CAST(LEAST(2.5, d) + 0 AS CHAR) FROM t1 WHERE id = 1", "20240131000000,0")
}

// Numeric aggregates read a hex literal (or an IF/CASE choosing one) as
// its number, and an outer aggregate in a subquery reads a date column
// as its number.
func TestAggregatesOfHexAndOuterDates(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	execAll(t, db, context.Background(), "CREATE TABLE t2 (id INT PRIMARY KEY, a INT)", "INSERT INTO t2 VALUES (1, 1), (2, 2)")
	check("SELECT CAST(SUM(0x41) AS CHAR), CAST(SUM(IF(a, id, 0x41)) AS CHAR), CAST(AVG(IF(a, id, 0x41)) AS CHAR), CAST(AVG(0x41) AS CHAR) FROM t1",
		"260,72,18,65.0000")
	check("SELECT CAST((SELECT SUM(t1.d) FROM t2 WHERE t2.a = 1) AS CHAR) FROM t1", "60711591335959")
}

// Two strings shaped like dates of different lengths compare as strings
// unless an operand is temporal, and ORDER BY of MAX/MIN of an ENUM
// column sorts by position.
func TestUntypedDateTextsAndEnumExtremeOrder(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	check("SELECT '2024-01-02' = '2024-01-02 00:00:00', '2024-01-02' < '2024-01-02 00:00:00', CAST('2024-01-02' AS DATE) = '2024-01-02 00:00:00', dd = '2024-01-31 00:00:00' FROM t1 WHERE id = 1",
		"false,true,true,true")
	execAll(t, db, context.Background(), "CREATE TABLE te (id INT PRIMARY KEY, e ENUM('x','b'))",
		"INSERT INTO te VALUES (1, 'b'), (2, 'x'), (3, NULL), (4, 'b')")
	check("SELECT id, MAX(e) FROM te GROUP BY id ORDER BY 2, 1", "3,<nil> 2,x 1,b 4,b")
	check("SELECT id FROM te GROUP BY id ORDER BY MIN(e) DESC, 1", "1 4 2 3")
}

// MIN/MAX of a TIME column keep its type in date functions and interval
// arithmetic, also when the aggregate is substituted into a grouped row.
func TestExtremeOfTimeColumnKeepsType(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	execAll(t, db, context.Background(), "CREATE TABLE tt2 (id INT PRIMARY KEY, g INT, tm TIME(2))",
		"INSERT INTO tt2 VALUES (1, 1, '01:00:00'), (2, 1, '10:00:00.50'), (3, 2, NULL)")
	check("SELECT MAX(tm) + INTERVAL 1 HOUR, CAST(MAX(tm) + INTERVAL 0 DAY AS CHAR) = CONCAT(CURDATE(), ' 10:00:00.50'), TIMESTAMP(MIN(tm)) = CONCAT(CURDATE(), ' 01:00:00.00') FROM tt2",
		"11:00:00.50,true,true")
	check("SELECT g, MAX(tm) + INTERVAL 1 HOUR, CAST(MAX(tm) AS DATETIME) IS NOT NULL FROM tt2 GROUP BY g ORDER BY g", "1,11:00:00.50,true 2,<nil>,false")
}

// CREATE TABLE ... AS SELECT types integer arithmetic over UNSIGNED
// columns by MySQL's display lengths: a signed column drops its sign
// position beside an unsigned operand, and -u is signed.
func TestUnsignedArithmeticCTASTypes(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	execAll(t, db, context.Background(),
		"CREATE TABLE ut2 (a TINYINT UNSIGNED, c INT UNSIGNED, i INT, s SMALLINT, d BIGINT UNSIGNED)",
		"CREATE TABLE sx AS SELECT i + c p1, i * a p2, s * a p3, i + a + 1 p4, -a p5, a + 1 p6, i + a p7, d + 1 p8 FROM ut2")
	check("SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'sx' ORDER BY ORDINAL_POSITION",
		"int unsigned bigint unsigned int unsigned bigint unsigned int int unsigned int unsigned bigint unsigned")
}

// _binary X'..' is a binary string, no hex literal: arithmetic and
// comparisons read its text, bit operators work on its bytes, and items
// are named with the introducer as written.
func TestBinaryIntroducedHexIsBinaryString(t *testing.T) {
	db, check := dfuzzSemanticsDB(t)
	check("SELECT _binary X'31' + 1, X'31' + 1, _binary X'31' = 49, CAST(_binary X'31' AS UNSIGNED), _binary X'4142' | 0, HEX(~_binary X'0F'), CAST(_binary X'40404040' | X'01020304' AS CHAR), HEX(_binary X'00FF00FF00FF' >> 8)",
		"2,50,false,1,0,F0,ABCD,0000FF00FF00")
	rows, err := db.Query(context.Background(), "SELECT _binary X'41', _binary X'31' + 1, _utf8mb4 X'41', _binary 'a', _utf8mb4'a' = 'a'")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if got, want := strings.Join(rows.Columns(), "|"), "_binary X'41'|_binary X'31' + 1|_utf8mb4 X'41'|a|_utf8mb4'a' = 'a'"; got != want {
		t.Errorf("columns: got %q, want %q", got, want)
	}
	execAll(t, db, context.Background(), "CREATE TABLE bx (id INT, b VARBINARY(4) DEFAULT (_binary X'FF00'), CHECK (b <> _binary X'EE'))", "INSERT INTO bx (id) VALUES (1)")
	check("SELECT id, HEX(b) FROM bx", "1,FF00")
	if _, err := db.Exec(context.Background(), "INSERT INTO bx (id, b) VALUES (2, _binary X'EE')"); err == nil {
		t.Error("CHECK with a binary string passed")
	}
}
