package protocol

import (
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Comparisons of strings whose collations MySQL cannot aggregate are 1267
// (two operands) or 1270 (three), in queries and data changes; a column
// declared in a character set the engine stores as UTF-8 (latin1) is left
// alone. Results are MySQL 8.4's.
func TestMySQLCollationMix(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	exec("CREATE TABLE cm1 (id INT PRIMARY KEY, a VARCHAR(10) COLLATE utf8mb4_unicode_ci, b VARCHAR(10) COLLATE utf8mb4_general_ci, " +
		"c VARCHAR(10) COLLATE utf8mb4_bin, d VARCHAR(10) CHARACTER SET latin1, e VARCHAR(10) COLLATE utf8mb4_0900_ai_ci)")
	exec("INSERT INTO cm1 VALUES (1, 'x', 'x', 'x', 'x', 'x')")
	exec("CREATE TABLE cm2 (id INT PRIMARY KEY, a VARCHAR(10) COLLATE utf8mb4_general_ci)")
	exec("INSERT INTO cm2 VALUES (1, 'x')")
	for _, c := range []struct {
		q    string
		code int
	}{
		{"SELECT a = b FROM cm1", 1267},
		{"SELECT a = e FROM cm1", 1267},
		{"SELECT cm1.id FROM cm1 JOIN cm2 ON cm1.a = cm2.a", 1267},
		{"SELECT a IN (b, 'x') FROM cm1", 1270},
		{"SELECT a LIKE b FROM cm1", 1267},
		{"SELECT a <=> LOWER(b) FROM cm1", 1267},
		{"SELECT STRCMP(a, b) FROM cm1", 1267},
		{"SELECT id FROM cm1 WHERE a BETWEEN b AND 'z'", 1270},
		{"SELECT id FROM cm1 WHERE id IN (SELECT id FROM cm2 WHERE cm2.a = cm1.a)", 1267},
		{"SELECT a = MAX(b) FROM cm1", 1267},
		{"UPDATE cm1 SET e = 'y' WHERE a = b", 1267},
		{"DELETE FROM cm1 WHERE a > b", 1267},
		{"SELECT '💡' >= CONVERT('_' USING latin1)", 1267},
		{"SELECT 'é' = CONVERT('é' USING ascii)", 1267},
		{"SELECT 'ä' >= CONVERT('_' USING greek)", 1267},
		{"SELECT '💡' >= CAST('_' AS CHAR CHARACTER SET latin1)", 1267},
	} {
		fails(c.q, c.code)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT a = c, a = d, d = 'é', a = CONVERT('x' USING latin1), e = CONVERT('x' USING latin1), a = b COLLATE utf8mb4_bin FROM cm1", "1|1|0|1|1|1"},
		{"SELECT 'a' >= CONVERT('_' USING latin1), 'é' = CONVERT('é' USING latin1), CAST('💡' AS CHAR) >= CONVERT('_' USING latin1)", "0|1|1"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}

// NULLIF has its first argument's collation, a binary column's charset
// wins over a character column's collation (in a comparison, an IN list
// item, a string function of it), and ELT's chosen hex literal is a
// number where IF's would be. Results are MySQL 8.4's.
func TestMySQLNullIfCollationAndBinaryColumns(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	exec("CREATE TABLE nf (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_general_ci, b VARBINARY(10))")
	exec("INSERT INTO nf VALUES (1, 'abc', 'x'), (2, 'ABC', 'abc')")
	for _, c := range []struct{ q, want string }{
		{"SELECT COLLATION(NULLIF('abc', 0x61)), COLLATION(NULLIF(0x61, 'abc')), STRCMP('QUJD', NULLIF('abc', 0x61))", "utf8mb4_0900_ai_ci|binary|1"},
		{"SELECT id, s = b, NULLIF(s, b), b = s, NULLIF(b, s), COLLATION(NULLIF(b, s)) FROM nf ORDER BY id", "1|0|abc|0|x|binary;2|0|ABC|0|abc|binary"},
		{"SELECT id FROM nf WHERE s IN (b, 'zz') OR s = UPPER(b)", ""},
		{"SELECT ELT(2, 0x41, 0x42) + 0, ELT(1, 0x41, 'x') + 0, LENGTH(SPACE(ELT(1, 0x05, 0x06))), REPEAT('a', ELT(1, 0x03)), LEFT('abcdef', ELT(1, 0x02))", "66|65|5|aaa|ab"},
		{"SELECT IF(1, ELT(1, 0x41), 2) + 0, ELT(1, IF(1, 0x41, 2)) + 0, ELT(3, 0x41, 0x42) + 0, ELT(0, 0x41) + 0, ELT(NULL, 0x41) + 0", "65|65|||"},
		{"SELECT LEFT('abcdef', IF(1, 0x02, 9)), REPEAT('a', CASE WHEN 1 THEN 0x03 END), SPACE(IF(1, 0x02, 0)) = '  '", "ab|aaa|1"},
		{"SELECT ELT(1, 0x41) BETWEEN 60 AND 70, ELT(1, 0x41) IN (65, 66), ELT(1, 0x41) IN ('A'), ELT(1, 0x41) DIV 1", "1|1|1|0"},
		{"SELECT IF(1, 0x41, '') BETWEEN 60 AND 70, IF(1, 0x41, 2) IN (65), NULLIF(0x41, 'x') BETWEEN 60 AND 70, NULLIF(0x41, 'x') IN (65)", "1|1|1|1"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}

// A WHERE reading a primary key range makes MySQL read the range and sort
// it rather than read an index on the sort or group keys (unless that
// index holds every column read and the WHERE is id <> v), also when the
// WHERE names the table; with a LIMIT it walks the index. Results are
// MySQL 8.4's.
func TestMySQLPrimaryKeyRangeFilesort(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE qa (id INT PRIMARY KEY, g INT, s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, f DOUBLE, KEY kg (g), KEY ks (s))")
	exec("INSERT INTO qa VALUES (1, 3, '10', -1e3), (2, NULL, 'ab', 2.25), (3, 3, '', -1e3), (4, -1, 'a ', 2.25), (5, 2, '9', 1e-3), " +
		"(6, 1, '', -1e3), (7, 0, 'A', 2.25), (8, 3, 'A', 0.5), (9, -1, 'a', 0.5), (10, 2, '10', 7), (11, 1, '', NULL)")
	for _, c := range []struct{ q, want string }{
		{"SELECT qa.s, SUM(qa.f), GROUP_CONCAT(qa.id ORDER BY qa.id) FROM qa WHERE qa.id >= 1 GROUP BY qa.s ORDER BY qa.s",
			"|-2000|3,6,11;10|-993|1,10;9|0.001|5;A|3.25|7,8,9;a |2.25|4;ab|2.25|2"},
		{"SELECT s, GROUP_CONCAT(f) FROM qa WHERE id <> 3 GROUP BY s", "|-1000;10|-1000,7;9|0.001;A|2.25,0.5,0.5;a |2.25;ab|2.25"},
		{"SELECT s, f FROM qa WHERE id >= 1 ORDER BY s", "|-1000;|-1000;|;10|-1000;10|7;9|0.001;A|2.25;A|0.5;a|0.5;a |2.25;ab|2.25"},
		{"SELECT s, f FROM qa WHERE id >= 1 ORDER BY s LIMIT 5", "|-1000;|-1000;|;10|-1000;10|7"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}

// A regular expression call of a binary and a character string is 3995
// when a statement without FROM is resolved, also where it never runs.
// Results are MySQL 8.4's.
func TestMySQLRegexpCharsetResolvedCalls(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("SET NAMES utf8mb4 COLLATE utf8mb4_0900_ai_ci")
	for _, q := range []string{
		"SELECT MAKE_SET(5, 1, REGEXP_INSTR(_binary 'Ab', 'a'))",
		"SELECT FIND_IN_SET(RPAD('6', -1, 'x'), GREATEST(REGEXP_REPLACE('Ab c', 'b', 0x616263), 3))",
		"SELECT CASE WHEN 0 THEN 0x61 REGEXP 'a' ELSE 1 END",
		"SELECT 1 FROM DUAL WHERE 0 AND REGEXP_LIKE('a', 0x61)",
		"SELECT (SELECT REGEXP_LIKE(0x61, 'a') FROM DUAL WHERE 0)",
	} {
		fails(q, 3995)
	}
	if got, want := rowsOf("SELECT REGEXP_LIKE(REGEXP_REPLACE('a', 'a', 'b'), 0x62), REGEXP_INSTR(RPAD(0x61, -1, 'x'), 'a'), REGEXP_LIKE(1, 0x31)"), "1||1"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// A DECIMAL result scale past 30 is shown at 30 digits in string
// contexts too (CONCAT, CAST AS CHAR, LENGTH), as MySQL caps it at
// DECIMAL_MAX_SCALE. Results are MySQL 8.4's.
func TestMySQLDecimalScaleCapInStrings(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE dq2 (id INT PRIMARY KEY, d DECIMAL(40,30), e DECIMAL(10,2))")
	exec("INSERT INTO dq2 VALUES (1, 8.860279158510308626542862414741, 1.25)")
	for _, c := range []struct{ q, want string }{
		{"SELECT CONCAT(d / 1.5), CAST(d / 1.5 AS CHAR), LENGTH(d / 1.5) FROM dq2", "5.906852772340205751028574943161|5.906852772340205751028574943161|32"},
		{"SELECT CONCAT(d / 3), CONCAT(d / e), CONCAT(1.000000000000000000000000000001 / 3) FROM dq2",
			"2.953426386170102875514287471580|7.088223326808246901234289931793|0.333333333333333333333333333334"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}

// SELECT DISTINCT of columns leading a covering index reads that index
// (the select list's order first) rather than the shortest covering key,
// so its rows come in that index's order; with a LIMIT MySQL reads the
// shortest key. Results are MySQL 8.4's.
func TestMySQLDistinctReadsOrderingIndex(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE dx (id INT PRIMARY KEY, c0 DATE, c1 TINYINT NOT NULL, c2 CHAR(3), KEY k0 (c1, c0), KEY k1 (c0, c2))")
	exec("INSERT INTO dx VALUES (1, '2025-12-31', 3, 'a'), (2, NULL, 1, 'b'), (3, '2023-05-05', 2, 'c'), (4, '2025-12-31', 1, 'a'), (5, '2024-01-01', 3, 'b'), (6, '2023-05-05', 0, NULL), (7, NULL, 2, 'z')")
	exec("CREATE TABLE dx2 (id INT PRIMARY KEY, a VARCHAR(5), b INT, c INT, KEY kb (b, a), KEY ka (a, b, c), KEY kc (c))")
	exec("INSERT INTO dx2 VALUES (1, 'z', 3, 1), (2, 'a', 1, 2), (3, 'm', 2, 3), (4, 'a', 3, 4), (5, NULL, 2, 5), (6, 'z', 1, 6)")
	for _, c := range []struct{ q, want string }{
		{"SELECT DISTINCT c0 FROM dx", ";2023-05-05;2024-01-01;2025-12-31"},
		{"SELECT DISTINCT c0 FROM dx LIMIT 2", "2023-05-05;"},
		{"SELECT DISTINCT a, b FROM dx2", "|2;a|1;a|3;m|2;z|1;z|3"},
		{"SELECT DISTINCT a FROM dx2 WHERE a > 'b'", "m;z"},
		{"SELECT DISTINCT a FROM dx2 WHERE b > 1", ";m;a;z"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}

// JSON functions stop at a NULL document or path without evaluating the
// arguments after it (a NULL value to set or search string is read on),
// and JSON_VALUE's path must be a string literal. Results are MySQL
// 8.4's.
func TestMySQLJSONNullArgumentStops(t *testing.T) {
	_, rowsOf, fails := partitionTestConn(t)
	bad := `JSON_REPLACE(CAST('"s"' AS JSON), '$[*].x', 's')`
	for _, q := range []string{
		"JSON_SET('[1]', NULL, " + bad + ")",
		"JSON_ARRAY_APPEND(NULL, '$', " + bad + ")",
		"JSON_EXTRACT(NULL, JSON_UNQUOTE(" + bad + "))",
		"JSON_CONTAINS('[1]', NULL, JSON_UNQUOTE(" + bad + "))",
		"JSON_MERGE_PRESERVE('[1]', NULL, " + bad + ")",
		"JSON_SEARCH('[1]', NULL, " + bad + ")",
		"JSON_OVERLAPS(NULL, " + bad + ")",
		"NULL MEMBER OF (" + bad + ")",
	} {
		if got := rowsOf("SELECT " + q); got != "" {
			t.Errorf("SELECT %s: got %q, want NULL", q, got)
		}
	}
	for _, q := range []string{
		"SELECT JSON_SET('[1]', '$', NULL, JSON_UNQUOTE(" + bad + "), 1)",
		"SELECT JSON_SEARCH('[1]', 'one', NULL, " + bad + ")",
		"SELECT JSON_MERGE_PATCH(NULL, " + bad + ")",
	} {
		fails(q, 3149)
	}
	fails("SELECT JSON_VALUE('{\"a\":1}', CONCAT('$', '.a'))", 1064)
	if got := rowsOf("SELECT JSON_VALUE('{\"a\":1}', _utf8mb4'$.a'), JSON_VALUE('{\"a\":1}', '$' '.a')"); got != "1|1" {
		t.Errorf("got %q, want 1|1", got)
	}
}

// A set operation's ORDER BY leaves ties as MySQL's filesort of its
// temporary table does (std::sort past 16 rows, the bounded queue with
// a LIMIT). Results are MySQL 8.4's.
func TestMySQLSetOpFilesortTies(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ut (id INT PRIMARY KEY, g INT, s VARCHAR(5))")
	exec("INSERT INTO ut VALUES (1,1,'a'),(2,2,'b'),(3,1,'c'),(4,3,'d'),(5,2,'e'),(6,1,'f'),(7,3,'g'),(8,2,'h'),(9,1,'i'),(10,3,'j'),(11,2,'k'),(12,1,'l')")
	for q, want := range map[string]string{
		"SELECT g, s FROM ut UNION ALL SELECT g, CONCAT(s, s) FROM ut ORDER BY g":                       "1|aa;1|ll;1|ii;1|ff;1|cc;1|a;1|l;1|i;1|f;1|c;2|h;2|k;2|bb;2|e;2|ee;2|hh;2|kk;2|b;3|j;3|g;3|dd;3|d;3|gg;3|jj",
		"SELECT g, s FROM ut UNION ALL SELECT g, CONCAT(s, s) FROM ut ORDER BY g LIMIT 5":               "1|a;1|ll;1|c;1|i;1|l",
		"SELECT g, s FROM ut UNION ALL SELECT g, CONCAT(s, s) FROM ut ORDER BY g DESC LIMIT 3 OFFSET 2": "3|d;3|dd;3|g",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}

// GREATEST/LEAST of a TIME and other values compare them as strings and
// return the chosen argument's text, a VARCHAR. Results are MySQL 8.4's.
func TestMySQLTimeExtremeIsText(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	if got := rowsOf("SELECT LEAST(TIME'00:00:00.0000', 0), GREATEST(TIME'00:00:00.0000', 0), LEAST(TIME'10:00:00', 9), LEAST(TIMEDIFF(1.0000, TRUE), 1 = 0)"); got != "0|00:00:00.0000|10:00:00|0" {
		t.Errorf("got %q", got)
	}
	exec("CREATE TABLE lx AS SELECT LEAST(TIME'00:00:00.0000', 0) v, LEAST(TIME'00:00:00', 0) w, LEAST(TIME'00:00:00.00', 1.5) x")
	if got := rowsOf("SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'lx' ORDER BY ORDINAL_POSITION"); got != "varchar(15);varchar(10);varchar(13)" {
		t.Errorf("types: got %q", got)
	}
	if got := rowsOf("SELECT * FROM lx"); got != "0|0|00:00:00.00" {
		t.Errorf("rows: got %q", got)
	}
}

// A multi-table UPDATE's SET value naming a column two tables have is
// 1052, a join's unknown bare name in WHERE is 1054 'where clause', and a
// VARCHAR or VARBINARY column copied into a shorter one of its kind
// (MySQL's field-to-field copy) is 1265, where other values are 1406.
// Results are MySQL 8.4's.
func TestMySQLJoinNamesAndFieldCopies(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE fa (id INT PRIMARY KEY, v INT, x INT)")
	exec("CREATE TABLE fb (id INT PRIMARY KEY, v INT, y INT)")
	exec("INSERT INTO fa VALUES (1, 1, 1)")
	exec("INSERT INTO fb VALUES (1, 2, 2)")
	fails("UPDATE fa JOIN fb ON fa.id = fb.id SET fa.x = v", 1052)
	fails("UPDATE fa, fb SET fa.x = y + v WHERE fa.id = fb.id", 1052)
	fails("UPDATE fa JOIN fb ON fa.id = fb.id SET fa.zz = y", 1054)
	fails("SELECT fa.id FROM fa JOIN fb ON fa.id = fb.id WHERE zz = 1", 1054)
	fails("UPDATE fa JOIN fb ON fa.id = fb.id SET fa.x = 1 WHERE fa.zz = 1", 1054)
	if got := rowsOf("SELECT x FROM fa"); got != "1" {
		t.Errorf("x: got %q", got)
	}

	exec("CREATE TABLE ws (id INT PRIMARY KEY, s VARCHAR(12), c CHAR(12), b VARBINARY(12))")
	exec("INSERT INTO ws VALUES (1, 'abcdefghij', 'abcdefghij', 'abcdefghij')")
	exec("CREATE TABLE wt (id INT PRIMARY KEY, v VARCHAR(8), b VARBINARY(8), w VARCHAR(12))")
	exec("INSERT INTO wt VALUES (1, NULL, NULL, 'abcdefghij')")
	fails("UPDATE wt JOIN ws ON ws.id = wt.id SET wt.v = s", 1265)
	fails("UPDATE wt SET v = w", 1265)
	fails("INSERT INTO wt (id, v) SELECT 2, s FROM ws", 1265)
	fails("INSERT INTO wt (id, b) SELECT 2, b FROM ws", 1265)
	fails("INSERT INTO wt (id, v) SELECT 2, c FROM ws", 1406)
	fails("UPDATE wt JOIN ws ON ws.id = wt.id SET wt.v = CONCAT(s)", 1406)
	fails("UPDATE wt SET v = 'abcdefghij'", 1406)
}

// JSON_VALID of a JSON-typed value is 1 whatever the value (an extracted
// number, CAST(1 AS JSON)). Results are MySQL 8.4's.
func TestMySQLJSONValidOfJSONValues(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	if got := rowsOf(`SELECT JSON_VALID(JSON_EXTRACT('[1,2]', '$[0]')), JSON_VALID(CAST(1 AS JSON)), JSON_VALID(CAST('2.5' AS JSON)), JSON_VALID(1), JSON_VALID('x')`); got != "1|1|1|0|0" {
		t.Errorf("got %q", got)
	}
	exec("CREATE TABLE jv (j JSON)")
	exec("INSERT INTO jv VALUES ('3')")
	if got := rowsOf("SELECT JSON_VALID(j), JSON_VALID(j->'$') FROM jv"); got != "1|1" {
		t.Errorf("column: got %q", got)
	}
}

// A comparison of a DATE expression with a string literal of no date is
// 1525 also as an operand of another comparison or IS NULL. Results are
// MySQL 8.4's.
func TestMySQLNestedTemporalConstantComparison(t *testing.T) {
	_, _, fails := partitionTestConn(t)
	fails("SELECT 1 < (DATE('2024-01-01') > '12x')", 1525)
	fails("SELECT ('2024-02-29' < (DATE('10:30:00') > '12x')) AS v", 1525)
	fails("SELECT (DATE('2024-01-01') > '12x') IS NULL", 1525)
}

// A predicate's truth value in a DECIMAL result column (IFNULL(a > 0,
// 2.5)) is written with the column's scale. Results are MySQL 8.4's.
func TestMySQLPredicateInDecimalColumn(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	if got := rowsOf("SELECT IFNULL(1 > 0, 2.5), COALESCE(1 IS NULL, 2.5), IFNULL('a' LIKE 'b', 2.5)"); got != "1.0|0.0|0.0" {
		t.Errorf("got %q", got)
	}
	exec("CREATE TABLE pq (i INT, d DECIMAL(5,2))")
	exec("INSERT INTO pq VALUES (1, 2.5)")
	if got := rowsOf("SELECT IFNULL(i > 0, d), COALESCE(i = 1, d) FROM pq"); got != "1.00|1.00" {
		t.Errorf("columns: got %q", got)
	}
}

// A DECIMAL user variable keeps a quotient's internal digits and has 30
// decimals as an operand. Results are MySQL 8.4's.
func TestMySQLDecimalUserVariables(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("SET @q = 1/7, @p = 1.50")
	if got := rowsOf("SELECT @q, @p, ROUND(@q, 3), CONCAT(@p)"); got != "0.142857142|1.50|0.143|1.50" {
		t.Errorf("values: got %q", got)
	}
	if got := rowsOf("SELECT @p + 1, -@p, ABS(@p), @p / 3, CONCAT(@p * 2)"); got != "2.500000000000000000000000000000|-1.500000000000000000000000000000|1.500000000000000000000000000000|0.500000000000000000000000000000|3.000000000000000000000000000000" {
		t.Errorf("operands: got %q", got)
	}
	exec("CREATE TABLE uv (i INT)")
	exec("INSERT INTO uv VALUES (1), (2), (4)")
	exec("SET @avg = (SELECT AVG(i) FROM uv)")
	if got := rowsOf("SELECT @avg"); got != "2.333333333" {
		t.Errorf("avg: got %q", got)
	}
}

// RANGE INTERVAL frames take compound units, fractional amounts (rounded,
// SECOND kept) and string amounts (their leading integer); a negative
// amount is 3586. Results are MySQL 8.4's.
func TestMySQLWindowFrameIntervalAmounts(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE wf2 (id INT PRIMARY KEY, t DATETIME(3))")
	exec("INSERT INTO wf2 VALUES (1,'2024-01-01 00:00:00'),(2,'2024-01-01 01:00:00'),(3,'2024-01-01 02:00:00'),(4,'2024-01-02 12:00:00'),(5,'2024-01-03 00:00:00.5')")
	for q, want := range map[string]string{
		"INTERVAL 1.4 HOUR":             "1;2;2;1;1",
		"INTERVAL 1.5 HOUR":             "1;2;3;1;1",
		"INTERVAL 0.5 DAY":              "1;2;3;1;2",
		"INTERVAL '1.5' HOUR":           "1;2;2;1;1",
		"INTERVAL '1 1' DAY_HOUR":       "1;2;3;1;2",
		"INTERVAL '0-1' YEAR_MONTH":     "1;2;3;4;5",
		"INTERVAL '36:0:1' HOUR_SECOND": "1;2;3;4;2",
	} {
		if got := rowsOf("SELECT COUNT(*) OVER (ORDER BY t RANGE BETWEEN " + q + " PRECEDING AND CURRENT ROW) FROM wf2 ORDER BY id"); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	fails("SELECT COUNT(*) OVER (ORDER BY t RANGE BETWEEN INTERVAL -1 HOUR PRECEDING AND CURRENT ROW) FROM wf2", 3586)
}

// CAST of a DATE value AS TIME is midnight. Results are MySQL 8.4's.
func TestMySQLDateCastAsTime(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ct (d DATE, y YEAR)")
	exec("INSERT INTO ct VALUES ('2024-01-31', 2024)")
	if got := rowsOf("SELECT CAST(d AS TIME), CAST(DATE'2024-01-01' AS TIME(2)), CAST(CURDATE() AS TIME), CAST(LAST_DAY(d) AS TIME), CAST(y AS TIME) FROM ct"); got != "00:00:00|00:00:00.00|00:00:00|00:00:00|00:20:24" {
		t.Errorf("got %q", got)
	}
}

// EXECUTE ... USING a DECIMAL user variable binds a DECIMAL argument: an
// operand with 30 decimals, a bare ? with its own digits. Results are
// MySQL 8.4's.
func TestMySQLExecuteDecimalVariable(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("SET @x = 1.50")
	exec("PREPARE q FROM 'SELECT ?, ? + 1, -?, CONCAT(?)'")
	if got := rowsOf("EXECUTE q USING @x, @x, @x, @x"); got != "1.50|2.500000000000000000000000000000|-1.500000000000000000000000000000|1.50" {
		t.Errorf("got %q", got)
	}
}

// Without ERROR_FOR_DIVISION_BY_ZERO in sql_mode a division by zero is
// NULL with no warning, in strict data changes too. Results are MySQL
// 8.4's.
func TestMySQLDivisionByZeroMode(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE dz (id INT PRIMARY KEY, v INT)")
	exec("SET sql_mode = 'STRICT_TRANS_TABLES'")
	exec("INSERT INTO dz VALUES (1, 1/0)")
	if got := rowsOf("SELECT COUNT(*) FROM dz WHERE v IS NULL"); got != "1" {
		t.Errorf("insert: got %q", got)
	}
	if got := rowsOf("SELECT 1/0, 5 MOD 0"); got != "|" {
		t.Errorf("select: got %q", got)
	}
	if got := rowsOf("SHOW WARNINGS"); got != "" {
		t.Errorf("warnings: got %q", got)
	}
	exec("SET sql_mode = 'TRADITIONAL'")
	fails("INSERT INTO dz VALUES (2, 1/0)", 1365)
	exec("SET sql_mode = DEFAULT")
	fails("INSERT INTO dz VALUES (3, 1/0)", 1365)
}

// DROP TABLE of several missing tables names them all and drops none.
// Results are MySQL 8.4's.
func TestMySQLDropTablesNamesEveryMissing(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE dz1 (id INT)")
	fails("DROP TABLE dz1, nope3, nope4", 1051)
	if got := rowsOf("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_NAME = 'dz1'"); got != "1" {
		t.Errorf("dz1 dropped: %q", got)
	}
}

// INSERT ... SELECT ... ON DUPLICATE KEY UPDATE uses InnoDB's bulk
// AUTO_INCREMENT reservations: duplicates give their value to the next
// row, and the counter ends past the batches of 1, 2, 4, ... values.
// Results are MySQL 8.4's.
func TestMySQLUpsertSelectAutoIncrement(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ai1 (id INT AUTO_INCREMENT PRIMARY KEY, u INT UNIQUE, n INT DEFAULT 0)")
	exec("CREATE TABLE ai2 (a INT)")
	exec("INSERT INTO ai1 (u) VALUES (1),(2),(3),(4),(5)")
	exec("INSERT INTO ai2 VALUES (1),(2)")
	exec("INSERT INTO ai1 (u) SELECT a FROM ai2 ON DUPLICATE KEY UPDATE n = n + 1")
	exec("INSERT INTO ai1 (u) VALUES (10)")
	exec("INSERT INTO ai2 VALUES (3),(4),(20)")
	exec("INSERT INTO ai1 (u) SELECT a FROM ai2 ORDER BY a ON DUPLICATE KEY UPDATE n = n + 1")
	exec("INSERT INTO ai1 (u) SELECT a + 100 FROM ai2 ORDER BY a ON DUPLICATE KEY UPDATE n = n + 1")
	exec("INSERT INTO ai1 (u) VALUES (13)")
	if got := rowsOf("SELECT GROUP_CONCAT(id ORDER BY id) FROM ai1 WHERE u IN (10, 20, 101, 120, 13)"); got != "7,8,9,13,16" {
		t.Errorf("got %q", got)
	}
}

// INSERT IGNORE ... SELECT reserves InnoDB's batches for the values its
// rows use: a skipped row's value goes to the next row, and a statement
// of duplicates only still uses one. Results are MySQL 8.4's.
func TestMySQLIgnoreSelectAutoIncrement(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE ai1 (id INT AUTO_INCREMENT PRIMARY KEY, u INT UNIQUE)")
	exec("CREATE TABLE ai2 (a INT)")
	exec("INSERT INTO ai1 (u) VALUES (1),(2),(3)")
	exec("INSERT INTO ai2 VALUES (1),(2)")
	exec("INSERT IGNORE INTO ai1 (u) SELECT a FROM ai2")
	exec("INSERT INTO ai1 (u) VALUES (50)")
	exec("INSERT INTO ai2 VALUES (7),(8),(9)")
	exec("INSERT IGNORE INTO ai1 (u) SELECT a FROM ai2 ORDER BY a")
	exec("INSERT INTO ai1 (u) VALUES (51)")
	if got := rowsOf("SELECT GROUP_CONCAT(id ORDER BY id) FROM ai1"); got != "1,2,3,5,6,7,8,9" {
		t.Errorf("got %q", got)
	}
}

// A recursive CTE member naming the CTE twice or in a subquery is 3577.
// Results are MySQL 8.4's.
func TestMySQLRecursiveTableReferencedOnce(t *testing.T) {
	_, rowsOf, fails := partitionTestConn(t)
	fails("WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT r.n + 1 FROM r, r AS r2 WHERE r.n < 3) SELECT * FROM r", 3577)
	fails("WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT n + 1 FROM (SELECT * FROM r) d WHERE n < 3) SELECT * FROM r", 3577)
	fails("WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT n + 1 FROM r WHERE n IN (SELECT n FROM r) AND n < 3) SELECT * FROM r", 3577)
	if got := rowsOf("WITH RECURSIVE r AS (SELECT 1 n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r"); got != "1;2;3" {
		t.Errorf("got %q", got)
	}
}

// CONVERT(hex USING cs) of a constant keeps cs's default collation, which
// wins a comparison with a literal. Results are MySQL 8.4's.
func TestMySQLConvertHexKeepsCharsetCollation(t *testing.T) {
	_, rowsOf, fails := partitionTestConn(t)
	if got := rowsOf("SELECT COLLATION(CONVERT(X'E282' USING latin1)), COLLATION(CONVERT(X'C3A7' USING utf8mb4)), CHARSET(CONVERT(X'E7' USING latin2))"); got != "latin1_swedish_ci|utf8mb4_0900_ai_ci|latin2" {
		t.Errorf("collations: got %q", got)
	}
	if got := rowsOf("SELECT 'a\\\\b' < CONVERT(X'E282' USING latin1), 'b' < CONVERT(X'82' USING latin1)"); got != "1|1" {
		t.Errorf("comparisons: got %q", got)
	}
	fails("SELECT REGEXP_REPLACE(CONVERT('%' USING latin1), 'a', 0x616263)", 3995)
	// An 8-bit character set takes any bytes; utf8mb4 refuses them.
	if got := rowsOf("SELECT CONVERT('a' USING latin1) = X'E2'"); got != "0" {
		t.Errorf("latin1 against bytes: got %q", got)
	}
	fails("SELECT CONVERT('a' USING utf8mb4) = X'E2'", 3854)
}

// An INSERT ... SELECT row refused while its values are filled (1264,
// 3140) allocates no AUTO_INCREMENT value; a duplicate row does. Results
// are MySQL 8.4's.
func TestMySQLRefusedSelectRowAutoIncrement(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE js (id INT PRIMARY KEY, i INT)")
	exec("INSERT INTO js VALUES (1, 5), (2, 6)")
	exec("CREATE TABLE jn (id INT AUTO_INCREMENT PRIMARY KEY, c JSON, u INT UNIQUE, t TINYINT)")
	fails("INSERT INTO jn (c) SELECT i FROM js", 3140)
	exec("INSERT INTO jn (c) VALUES ('1')")
	fails("INSERT INTO jn (c, t) SELECT '1', i * 100 FROM js", 1264)
	exec("INSERT INTO jn (c) VALUES ('1')")
	fails("INSERT INTO jn (c, u) SELECT '1', 7 FROM js", 1062)
	exec("INSERT INTO jn (c) VALUES ('1')")
	fails("INSERT INTO jn (c, t) SELECT '1', IF(i = 6, 1000, 1) FROM js", 1264)
	exec("INSERT INTO jn (c) VALUES ('1')")
	if got := rowsOf("SELECT GROUP_CONCAT(id ORDER BY id) FROM jn"); got != "1,2,6,8" {
		t.Errorf("got %q", got)
	}
}

// GREATEST/LEAST of an IF/CASE takes its widest DECIMAL branch's scale,
// and GREATEST/LEAST of a TIME and other values is a string branch of
// COALESCE/IFNULL/IF. Results are MySQL 8.4's.
func TestMySQLExtremeBranchScales(t *testing.T) {
	_, rowsOf, _ := partitionTestConn(t)
	if got := rowsOf("SELECT GREATEST(IF(1, 100, 1.0000), -1), CONCAT(GREATEST(IF(1, 100, 1.0000), -1)), LEAST(IF(0, 1.25, 3), 9)"); got != "100.0000|100.0000|3.00" {
		t.Errorf("extremes: got %q", got)
	}
	if got := rowsOf("SELECT COALESCE(1.50, LEAST(0.1, CAST('01:00:00' AS TIME))), COALESCE(100.0000, LEAST(0.1, TIMEDIFF('01:00:00', '00:00:00')))"); got != "1.50|100.0000" {
		t.Errorf("text branches: got %q", got)
	}
}

// Day and time-unit interval arithmetic counts MySQL's day numbers: year
// 0 has 365 days, its day numbers (and day 0) are 0000-00-00 with the
// time kept. Results are MySQL 8.4's.
func TestMySQLIntervalYearZeroDays(t *testing.T) {
	_, rowsOf, _ := partitionTestConn(t)
	if got := rowsOf("SELECT DATE_ADD('0000-01-01', INTERVAL 365 DAY), DATE_ADD('0000-01-01', INTERVAL 366 DAY), DATE_SUB('0000-01-01', INTERVAL 1 DAY)"); got != "0001-01-01|0001-01-02|0000-00-00" {
		t.Errorf("days: got %q", got)
	}
	if got := rowsOf("SELECT DATE_ADD('0000-01-01 10:00:00', INTERVAL -11 HOUR), '0000-01-01' - INTERVAL 1 SECOND"); got != "0000-00-00 23:00:00|0000-00-00 23:59:59" {
		t.Errorf("times: got %q", got)
	}
	if got := rowsOf("SELECT TIMESTAMPDIFF(DAY, '0000-01-01', '0001-01-01')"); got != "365" {
		t.Errorf("TIMESTAMPDIFF: got %q", got)
	}
}

// COLLATION() of a derived table's column is the column's collation, and
// COERCIBILITY() of a numeric or temporal column is 5. Results are MySQL
// 8.4's.
func TestMySQLDerivedCollationAndCoercibility(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE cs1 (a VARCHAR(5) COLLATE utf8mb4_bin, c TEXT COLLATE utf8mb4_0900_ai_ci, d INT, e DATE, b BLOB)")
	exec("INSERT INTO cs1 VALUES ('x', 'z', 1, '2024-01-01', 'q')")
	if got := rowsOf("SELECT COLLATION(a), COLLATION(c), COLLATION(x) FROM (SELECT a, c, UPPER(c) x FROM cs1) t"); got != "utf8mb4_bin|utf8mb4_0900_ai_ci|utf8mb4_0900_ai_ci" {
		t.Errorf("derived collations: got %q", got)
	}
	if got := rowsOf("SELECT COERCIBILITY(a), COERCIBILITY(d), COERCIBILITY(e), COERCIBILITY(b) FROM cs1"); got != "2|5|5|2" {
		t.Errorf("coercibility: got %q", got)
	}
	if got := rowsOf("SELECT COERCIBILITY(x) FROM (SELECT d x FROM cs1) t"); got != "5" {
		t.Errorf("derived coercibility: got %q", got)
	}
}

// SET of a boolean system variable takes 0, 1, ON and OFF only: other
// values are 1231, a fraction 1232. Results are MySQL 8.4's.
func TestMySQLBooleanVariableValues(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	for _, q := range []string{"SET autocommit = 'maybe'", "SET autocommit = '1'", "SET autocommit = 2", "SET autocommit = NULL", "SET foreign_key_checks = 'true'"} {
		fails(q, 1231)
	}
	fails("SET autocommit = 1.5", 1232)
	exec("SET sql_safe_updates = 'on'")
	exec("SET unique_checks = FALSE")
	if got := rowsOf("SELECT @@sql_safe_updates, @@unique_checks, @@autocommit"); got != "1|0|1" {
		t.Errorf("switches: got %q", got)
	}
}

// A DECIMAL value with more than 45 integer digits keeps the fractional
// digits its last nine-digit words hold (MySQL's nine words), not the
// result scale. Results are MySQL 8.4's.
func TestMySQLDecimalWordLimit(t *testing.T) {
	_, rowsOf, _ := partitionTestConn(t)
	got := rowsOf("SELECT CAST('99999999999999999999999999999999999' AS DECIMAL(65,30)) * CAST('99999999999.123456789012345678901234567' AS DECIMAL(65,30))")
	if want := "9999999999912345678899999999999999900000000000.876543211000000000000000000"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	// CAST AS CHAR writes the same digits.
	got = rowsOf("SELECT CAST(CAST(34999999999999999999999999999999999.5 AS DECIMAL(65,30)) * CAST(34999999999999999999999999999999999.5 AS DECIMAL(65,30)) AS CHAR)")
	if want := "1224999999999999999999999999999999947500000000000000000000000000000000.500000000"; got != want {
		t.Errorf("CAST AS CHAR: got %q, want %q", got, want)
	}
}

// ENUM and flag-set system variables check their values, and
// AES_ENCRYPT/AES_DECRYPT follow block_encryption_mode. Results are
// MySQL 8.4's.
func TestMySQLEnumVariablesAndAESModes(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	fails("SET completion_type = 'xyz'", 1231)
	fails("SET completion_type = 5", 1231)
	fails("SET explain_format = 2.0", 1232)
	fails("SET session_track_gtids = 'xyz'", 1231)
	fails("SET default_storage_engine = 'nope'", 1286)
	fails("SET optimizer_switch = 'mrr=off,mrr=on'", 1231)
	fails("SET block_encryption_mode = 'aes-512-cbc'", 1231)
	exec("SET completion_type = 0")
	exec("SET explain_format = 'tree'")
	exec("CREATE TABLE ef (id INT PRIMARY KEY, v INT)")
	if got := rowsOf("EXPLAIN SELECT v FROM ef"); !strings.HasPrefix(got, "-> ") {
		t.Errorf("EXPLAIN under explain_format TREE: got %q", got)
	}
	exec("SET default_storage_engine = 'myisam'")
	exec("SET optimizer_trace = 'enabled=on'")
	if got := rowsOf("SELECT @@completion_type, @@explain_format, @@default_storage_engine, @@optimizer_trace"); got != "NO_CHAIN|TREE|MyISAM|enabled=on,one_line=off" {
		t.Errorf("variables: got %q", got)
	}
	for mode, want := range map[string]string{
		"aes-192-cfb1":   "4325BA87",
		"aes-128-cfb8":   "06D5B87BC21FFA71D2C2FFF468735C2F2DD4BD33F19A9F",
		"aes-128-ofb":    "068817FEBDF5663B577B6E6287A22428A5978C2DD7C1F4",
		"aes-256-cfb128": "",
	} {
		exec("SET block_encryption_mode = '" + mode + "'")
		text := "textlonger than sixteen"
		if mode == "aes-192-cfb1" {
			text = "text"
		}
		got := rowsOf("SELECT HEX(AES_ENCRYPT('" + text + "', 'key', '1234567890123456')), AES_DECRYPT(AES_ENCRYPT('" + text + "', 'key', '1234567890123456'), 'key', '1234567890123456')")
		if want != "" && got != want+"|"+text {
			t.Errorf("%s: got %q", mode, got)
		}
		if !strings.HasSuffix(got, "|"+text) {
			t.Errorf("%s: no round trip, %q", mode, got)
		}
	}
	exec("SET block_encryption_mode = 'aes-256-cbc'")
	if got := rowsOf("SELECT HEX(AES_ENCRYPT('text', 'a much longer key than thirty two bytes long ok', '1234567890123456'))"); got != "22965363629DD297FB7057F5C28CFABE" {
		t.Errorf("cbc: got %q", got)
	}
	fails("SELECT AES_ENCRYPT('text', 'key')", 1582)
	fails("SELECT AES_ENCRYPT('text', 'key', '123')", 1882)
	// Key derivation functions.
	for q, want := range map[string]string{
		"SELECT HEX(AES_ENCRYPT('text', 'key', '1234567890123456', 'hkdf', 'salt', 'info'))":                     "8EC3809A498FD3573159A00EC7861637",
		"SELECT HEX(AES_ENCRYPT('text', 'key', '1234567890123456', 'pbkdf2_hmac', 'salt', 10000))":               "078D4A056E4D82C77AD3B22733217E07",
		"SELECT AES_DECRYPT(AES_ENCRYPT('t', 'k', '1234567890123456', 'hkdf'), 'k', '1234567890123456', 'hkdf')": "t",
	} {
		if got := rowsOf(q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	exec("SET block_encryption_mode = DEFAULT")
	fails("SELECT AES_ENCRYPT('text', 'key', NULL, 'HKDF')", 3235)
	fails("SELECT AES_ENCRYPT('text', 'key', NULL, 'pbkdf2_hmac', 'salt', 10)", 3236)
	fails("SELECT AES_ENCRYPT('text', 'key', NULL, 'hkdf', NULL)", 3238)
	if got := rowsOf("SELECT HEX(AES_ENCRYPT('text', 'key'))"); got != "15E36637363712FC2E699B9C95B75393" {
		t.Errorf("ecb: got %q", got)
	}
}

// SET checks a variable's scope before its value, and character set,
// collation and DOUBLE variables check theirs. Results are MySQL 8.4's.
func TestMySQLVariableScopes(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	fails("SET max_connections = 10", 1229)
	fails("SET SESSION max_connections = 10", 1229)
	fails("SET GLOBAL timestamp = 1", 1228)
	fails("SET port = 3", 1238)
	fails("SET GLOBAL version = 'x'", 1238)
	fails("SET SESSION character_set_server = 'nope'", 1115)
	fails("SET SESSION collation_server = 'nope'", 1273)
	fails("SET SESSION collation_server = NULL", 1231)
	fails("SET SESSION default_collation_for_utf8mb4 = 'utf8mb4_bin'", 3721)
	fails("SET SESSION long_query_time = '2.5'", 1232)
	fails("SELECT @@SESSION.max_connections", 1238)
	fails("SELECT @@LOCAL.version", 1238)
	fails("SELECT @@GLOBAL.timestamp", 1238)
	exec("SET SESSION session_track_gtids = OWN_GTID")
	exec("SET SESSION character_set_database = 'utf8'")
	exec("SET SESSION collation_database = 'UTF8_BIN'")
	if got := rowsOf("SELECT @@session_track_gtids, @@character_set_database, @@collation_database"); got != "OWN_GTID|utf8mb3|utf8mb3_bin" {
		t.Errorf("got %q", got)
	}
}

// div_precision_increment sets the digits a division and AVG add to their
// scale (do_div_mod computes with it). Results are MySQL 8.4's.
func TestMySQLDivPrecisionIncrement(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE dp (id INT PRIMARY KEY, d DECIMAL(6,2), i INT)")
	exec("INSERT INTO dp VALUES (1, 1.25, 3), (2, 2.50, 4), (3, 0.33, 7)")
	exec("SET div_precision_increment = 2")
	if got := rowsOf("SELECT 1/3, 10/4, AVG(d), AVG(i) FROM dp"); got != "0.33|2.50|1.3600|4.67" {
		t.Errorf("increment 2: got %q", got)
	}
	exec("SET div_precision_increment = 0")
	if got := rowsOf("SELECT 1/3, 7/2, AVG(i) FROM dp"); got != "0|3|4" {
		t.Errorf("increment 0: got %q", got)
	}
	exec("SET div_precision_increment = 10")
	if got := rowsOf("SELECT 2/7"); got != "0.2857142857" {
		t.Errorf("increment 10: got %q", got)
	}
}

// sql_notes = 0 keeps notes out of the diagnostics area and its count;
// max_error_count caps the conditions kept, not warning_count. Results are
// MySQL 8.4's.
func TestMySQLSQLNotesAndMaxErrorCount(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("SET sql_notes = 0")
	exec("DROP TABLE IF EXISTS zz1")
	if got := rowsOf("SELECT @@warning_count"); got != "0" {
		t.Errorf("sql_notes = 0: warning_count %q", got)
	}
	exec("SET sql_notes = 1")
	exec("SET max_error_count = 1")
	exec("DROP TABLE IF EXISTS zz1, zz2, zz3")
	if got := rowsOf("SHOW WARNINGS"); strings.Contains(got, ";") || !strings.HasPrefix(got, "Note|1051|") || !strings.HasSuffix(got, ".zz1'") {
		t.Errorf("max_error_count = 1: SHOW WARNINGS %q", got)
	}
	if got := rowsOf("SELECT @@warning_count"); got != "3" {
		t.Errorf("max_error_count = 1: warning_count %q", got)
	}
}

// sql_mode ALLOW_INVALID_DATES, HIGH_NOT_PRECEDENCE and REAL_AS_FLOAT.
// Results are MySQL 8.4's.
func TestMySQLSQLModeParserAndDateSwitches(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("SET sql_mode = 'HIGH_NOT_PRECEDENCE'")
	if got := rowsOf("SELECT NOT 1 BETWEEN -5 AND 5, NOT 0 = 1, NOT 1 + 1"); got != "1|1|1" {
		t.Errorf("HIGH_NOT_PRECEDENCE: got %q", got)
	}
	exec("SET sql_mode = DEFAULT")
	if got := rowsOf("SELECT NOT 1 BETWEEN -5 AND 5, NOT 0 = 1, NOT 1 + 1"); got != "0|1|0" {
		t.Errorf("default precedence: got %q", got)
	}
	exec("SET sql_mode = 'REAL_AS_FLOAT'")
	exec("CREATE TABLE rf (r REAL)")
	if got := rowsOf("SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'rf'"); got != "float" {
		t.Errorf("REAL_AS_FLOAT: column type %q", got)
	}
	exec("SET sql_mode = 'ALLOW_INVALID_DATES,STRICT_TRANS_TABLES'")
	exec("CREATE TABLE ad (d DATE, dt DATETIME)")
	exec("INSERT INTO ad VALUES ('2024-02-31', '2023-04-31 10:00:00')")
	fails("INSERT INTO ad (d) VALUES ('2024-02-32')", 1292)
	if got := rowsOf("SELECT d, dt FROM ad"); got != "2024-02-31|2023-04-31 10:00:00" {
		t.Errorf("ALLOW_INVALID_DATES: got %q", got)
	}
	exec("SET sql_mode = DEFAULT")
	fails("INSERT INTO ad (d) VALUES ('2024-02-31')", 1292)
}

// auto_increment_increment and auto_increment_offset: generated values
// follow the series, and the counter keeps InnoDB's next value. Results
// are MySQL 8.4's.
func TestMySQLAutoIncrementIncrementOffset(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE TABLE ai5 (id INT AUTO_INCREMENT PRIMARY KEY, v INT UNIQUE)")
	exec("SET SESSION auto_increment_increment = 3, auto_increment_offset = 2")
	exec("INSERT INTO ai5 (v) VALUES (1), (2)")
	exec("INSERT IGNORE INTO ai5 (v) VALUES (1), (3)")
	exec("INSERT INTO ai5 (v) VALUES (4), (1) ON DUPLICATE KEY UPDATE v = v + 10")
	exec("INSERT INTO ai5 (v) SELECT 50 UNION ALL SELECT 51 UNION ALL SELECT 52")
	exec("REPLACE INTO ai5 (v) VALUES (50), (60)")
	fails("INSERT INTO ai5 (v) VALUES (70), (70)", 1062)
	exec("INSERT INTO ai5 (v) VALUES (71)")
	if got := rowsOf("SELECT GROUP_CONCAT(id ORDER BY id) FROM ai5"); got != "2,5,8,14,23,26,29,32,41" {
		t.Errorf("series: got %q", got)
	}
	exec("INSERT INTO ai5 (id, v) VALUES (100, 80)")
	exec("SET SESSION auto_increment_increment = 1, auto_increment_offset = 1")
	exec("INSERT INTO ai5 (v) VALUES (81)") // InnoDB's next value after 100 was 101 (series 2, 5, ...)
	exec("SET SESSION auto_increment_increment = 5, auto_increment_offset = 10")
	exec("INSERT INTO ai5 (v) VALUES (82)") // an offset past the increment: multiples of it
	if got := rowsOf("SELECT GROUP_CONCAT(id ORDER BY id) FROM ai5 WHERE v >= 80"); got != "100,101,105" {
		t.Errorf("after explicit value: got %q", got)
	}
}

// sql_auto_is_null = 1: WHERE auto_col IS NULL finds LAST_INSERT_ID()'s
// row. Results are MySQL 8.4's.
func TestMySQLSQLAutoIsNull(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE an (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
	exec("INSERT INTO an (v) VALUES (5), (6), (7)")
	if got := rowsOf("SELECT id FROM an WHERE id IS NULL"); got != "" {
		t.Errorf("sql_auto_is_null off: got %q", got)
	}
	exec("SET sql_auto_is_null = 1")
	if got := rowsOf("SELECT id FROM an WHERE id IS NULL"); got != "1" {
		t.Errorf("IS NULL: got %q", got)
	}
	if got := rowsOf("SELECT id FROM an WHERE id IS NULL AND v > 0"); got != "" {
		t.Errorf("IS NULL inside AND: got %q", got)
	}
	exec("INSERT INTO an (v) VALUES (8)")
	if got := rowsOf("SELECT x.id FROM an x JOIN an y ON x.id = y.id WHERE x.id IS NULL"); got != "4" {
		t.Errorf("join: got %q", got)
	}
}

// show_create_table_verbosity shows InnoDB's ROW_FORMAT=DYNAMIC when the
// table gave none, as MySQL 8.4 does.
func TestMySQLShowCreateTableVerbosity(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE vb (a INT)")
	exec("SET SESSION show_create_table_verbosity = 1")
	if got := rowsOf("SHOW CREATE TABLE vb"); !strings.HasSuffix(got, " ROW_FORMAT=DYNAMIC") {
		t.Errorf("verbose: got %q", got)
	}
	exec("SET SESSION show_create_table_verbosity = 0")
	if got := rowsOf("SHOW CREATE TABLE vb"); strings.Contains(got, "ROW_FORMAT") {
		t.Errorf("not verbose: got %q", got)
	}
}

// max_sp_recursion_depth allows that many recursive CALLs (1456 past it,
// naming the limit). Results are MySQL 8.4's.
func TestMySQLMaxSPRecursionDepth(t *testing.T) {
	exec, rowsOf, fails := partitionTestConn(t)
	exec("CREATE PROCEDURE fact(IN n INT, INOUT r BIGINT) BEGIN IF n > 1 THEN SET r = r * n; CALL fact(n - 1, r); END IF; END")
	exec("SET @r = 1")
	fails("CALL fact(5, @r)", 1456)
	exec("SET max_sp_recursion_depth = 10")
	exec("CALL fact(5, @r)")
	if got := rowsOf("SELECT @r"); got != "120" {
		t.Errorf("depth 10: got %q", got)
	}
	exec("SET max_sp_recursion_depth = 2")
	fails("CALL fact(5, @r)", 1456)
}

// TestMySQLTextResultLengths: a string function's result past VARCHAR's
// keeps its length (UPPER of a TEXT column is MySQL's 262,140-byte
// result, a MEDIUM_BLOB, and beside a CHAR in a set operation a
// mediumtext column), and text BLOB lengths are their byte limits times
// the result character set's longest character, as MySQL sends them.
func TestMySQLTextResultLengths(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE tl (t TEXT, tt TINYTEXT, mt MEDIUMTEXT, c CHAR(2))")
	exec("CREATE TABLE tl1 AS SELECT UPPER(t) a FROM tl UNION SELECT c FROM tl")
	exec("CREATE TABLE tl2 AS SELECT CONCAT(t, 'x') a, UPPER(mt) b FROM tl")
	exec("CREATE TABLE tl3 AS SELECT CAST(t AS CHAR) a, t COLLATE utf8mb4_bin b, IF(1, t, c) d FROM tl")
	exec("CREATE TABLE tl4 AS SELECT CAST(t AS CHAR) a FROM tl UNION SELECT c FROM tl")
	exec("CREATE TABLE tb (b BLOB)")
	exec("CREATE TABLE tl5 AS SELECT CONCAT(b, 'x') a FROM tb")
	if got, want := rowsOf("SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME IN ('tl1', 'tl2', 'tl3', 'tl4', 'tl5') ORDER BY TABLE_NAME, ORDINAL_POSITION"), "a|mediumtext;a|longtext;b|longtext;a|text;b|longtext;d|longtext;a|mediumtext;a|longblob"; got != want {
		t.Errorf("CTAS types = %q, want %q", got, want)
	}
	cases := map[string]uint32{"TINYTEXT": 1020, "DECLTEXT": 262140, "MEDIUMTEXT": 67108860, "LONGTEXT": 4294967295, "LONGTEXT(65535)": 1048560, "LONGTEXT(16777215)": 67108860 * 4, "LONGBLOB(65539)": 65539}
	for hint, want := range cases {
		if _, _, length, _, _ := mysqlColumnTypeForSQL(hint); length != want {
			t.Errorf("%s: length %d, want %d", hint, length, want)
		}
	}
	if got := blobResultLength(65535, 1); got != 65535 {
		t.Errorf("latin1 TEXT length %d, want 65535", got)
	}
}

// TestMySQLDeleteOrderLimitReadsRange: DELETE ... ORDER BY ... LIMIT
// reads the rows its WHERE's index range gives and sorts them whole, ties
// in the range's order, even when another index gives the ORDER BY's
// order, as MySQL 8.4 deletes them; UPDATE's sort breaks ties by key.
func TestMySQLDeleteOrderLimitReadsRange(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	setup := func() {
		exec("DROP TABLE IF EXISTS dr")
		exec("CREATE TABLE dr (id INT PRIMARY KEY, a INT, b INT, c VARCHAR(5), UNIQUE KEY ua (a), KEY kb (b))")
		exec("INSERT INTO dr VALUES (1, NULL, 1, 'x'), (2, NULL, 3, 'x'), (3, NULL, 1, 'y'), (4, 3, NULL, 'y'), (5, 14, 4, 'x'), (6, 15, 3, 'y'), (7, NULL, 1, 'y'), (8, 17, 3, 'x'), (9, 1, 1, NULL), (12, 30, 2, NULL)")
	}
	for _, c := range []struct{ stmt, want string }{
		{"DELETE FROM dr WHERE b BETWEEN 1 AND 4 ORDER BY a LIMIT 2", "2,4,5,6,7,8,9,12"},
		{"DELETE FROM dr WHERE b IN (1, 2, 3, 4) ORDER BY a LIMIT 3", "2,4,5,6,8,9,12"},
		{"UPDATE dr SET c = 'Z' WHERE b BETWEEN 1 AND 4 ORDER BY a LIMIT 2", "3,4,5,6,7,8,9,12"},
	} {
		setup()
		exec(c.stmt)
		if got := rowsOf("SELECT GROUP_CONCAT(id ORDER BY id) FROM dr WHERE c IS NULL OR c <> 'Z'"); got != c.want {
			t.Errorf("%s: left %s, want %s", c.stmt, got, c.want)
		}
	}
}

// TestMySQLPrepareMetadataBeforePlanning: MySQL 8.4's COM_STMT_PREPARE
// response describes the statement before it plans a temporary table:
// MAX of a DATETIME in a grouped query is a hybrid string item (result
// character set, 76 bytes), and COUNT(*) of a grouped query and a window
// are computed numbers flagged BINARY. A hex literal is UNSIGNED with
// decimals 0, and PERCENT_RANK() OVER () a DOUBLE without rows to infer
// it from.
func TestMySQLPrepareMetadataBeforePlanning(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(t.Context(), "CREATE TABLE pmb (id INT, t DATETIME)"); err != nil {
		t.Fatal(err)
	}
	prepare := func(sql string) []parsedColumnDefinition {
		client, conn := newTestClient(db)
		if err := client.handleStmtPrepare(sql); err != nil {
			t.Fatalf("prepare %s: %v", sql, err)
		}
		packets := readWrittenPacketsForTest(t, conn.writeBuf.Bytes())
		var defs []parsedColumnDefinition
		for _, p := range packets[1:] {
			if len(p) > 0 && p[0] == 0x03 { // a column definition starts with the catalog "def"
				defs = append(defs, parseColumnDefinitionForTest(t, p))
			}
		}
		return defs
	}
	defs := prepare("SELECT MAX(t) m, DATE(MAX(t)) d, COUNT(*) c FROM pmb GROUP BY id")
	if len(defs) != 3 {
		t.Fatalf("%d column definitions", len(defs))
	}
	if m := defs[0]; m.charset == mysqlCharsetBinary || m.length != 76 || m.flags&mysqlColumnFlagBinary != 0 {
		t.Errorf("MAX(t): charset %d length %d flags %#x, want text, 76, not BINARY", m.charset, m.length, m.flags)
	}
	if d := defs[1]; d.charset != mysqlCharsetBinary || d.length != 10 {
		t.Errorf("DATE(MAX(t)): charset %d length %d, want binary, 10", d.charset, d.length)
	}
	if c := defs[2]; c.flags&mysqlColumnFlagBinary == 0 {
		t.Errorf("COUNT(*): flags %#x, want BINARY", c.flags)
	}
	defs = prepare("SELECT 0x41 h, b'1' b, PERCENT_RANK() OVER () p, COUNT(*) OVER () n FROM pmb")
	if len(defs) != 4 {
		t.Fatalf("%d column definitions", len(defs))
	}
	if h := defs[0]; h.decimals != 0 || h.flags&mysqlColumnFlagUnsigned == 0 {
		t.Errorf("0x41: decimals %d flags %#x, want 0, UNSIGNED", h.decimals, h.flags)
	}
	if b := defs[1]; b.decimals != 0 || b.flags&mysqlColumnFlagUnsigned != 0 {
		t.Errorf("b'1': decimals %d flags %#x, want 0, signed", b.decimals, b.flags)
	}
	if p := defs[2]; p.typ != MySQLTypeDouble {
		t.Errorf("PERCENT_RANK(): type %d, want DOUBLE", p.typ)
	}
	if n := defs[3]; n.flags&mysqlColumnFlagBinary == 0 {
		t.Errorf("COUNT(*) OVER (): flags %#x, want BINARY", n.flags)
	}
	// A set operation's columns are MySQL's type holders there.
	defs = prepare("SELECT t, id FROM pmb UNION SELECT t, id FROM pmb")
	if len(defs) != 2 {
		t.Fatalf("%d column definitions", len(defs))
	}
	if u := defs[0]; u.charset == mysqlCharsetBinary || u.length != 76 {
		t.Errorf("UNION of DATETIME: charset %d length %d, want text, 76", u.charset, u.length)
	}
	if u := defs[1]; u.flags&mysqlColumnFlagBinary == 0 {
		t.Errorf("UNION of INT: flags %#x, want BINARY", u.flags)
	}
	// A computed DOUBLE is 23 long, MAX of a DOUBLE column the column's 22.
	if _, err := db.Exec(t.Context(), "CREATE TABLE pmf (f DOUBLE)"); err != nil {
		t.Fatal(err)
	}
	defs = prepare("SELECT f + 1, SUM(f), MAX(f), f FROM pmf")
	if len(defs) != 4 {
		t.Fatalf("%d column definitions", len(defs))
	}
	for i, want := range []uint32{23, 23, 22, 22} {
		if defs[i].length != want {
			t.Errorf("%s: length %d, want %d", defs[i].name, defs[i].length, want)
		}
	}
}
