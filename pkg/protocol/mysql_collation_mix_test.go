package protocol

import "testing"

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
