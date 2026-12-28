package protocol

import (
	"fmt"
	"strings"
	"testing"
)

// KEY partitioning places rows where MySQL 8.4 does (its key hash over
// the stored bytes of integer, DATE, DATETIME, YEAR and binary string
// columns), so PARTITION (p) selections, EXCHANGE PARTITION and dumps
// agree with MySQL. Placements below are MySQL 8.4's.
func TestMySQLKeyPartitionHash(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE k2 (n INT, b BIGINT, t TINYINT, d DATE, dt DATETIME, dt3 DATETIME(3), y YEAR, vb VARCHAR(20) COLLATE utf8mb4_bin, u SMALLINT UNSIGNED, m MEDIUMINT, c CHAR(5) COLLATE utf8mb4_bin)")
	exec("INSERT INTO k2 WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 12) SELECT n, n * 1000003 - 70000000, (n % 256) - 128, DATE_ADD('1999-12-25', INTERVAL n * 37 DAY), DATE_ADD('2001-03-04 05:06:07', INTERVAL n * 7777 SECOND), DATE_ADD('2001-03-04 05:06:07.123', INTERVAL n * 777777 MICROSECOND), 1901 + n, CONCAT('Ab', n, IF(n % 3 = 0, '  ', '')), n * 400, n * 50000 - 3000000, CONCAT('c', n) FROM r")
	placed := func(table string, parts int) string {
		var out []string
		for p := 0; p < parts; p++ {
			got := rowsOf(fmt.Sprintf("SELECT GROUP_CONCAT(n ORDER BY n) FROM %s PARTITION (p%d)", table, p))
			if got == "" || got == "<nil>" {
				got = "-"
			}
			out = append(out, got)
		}
		return strings.Join(out, ";")
	}
	for _, c := range []struct{ key, want string }{
		{"b", "1,9;3,11;5;4;6;2,8;7,10,12"},
		{"t", "3,4;-;9,10;5,6;1,2;11,12;7,8"},
		{"d", "2,3,8,9;10;11;1,4;-;12;5,6,7"},
		{"dt", "6,11;2,12;4,7,8;5;-;1,3,9,10;-"},
		{"dt3", "-;-;2,9,10;4,5;7;6,8,11,12;1,3"},
		{"y", "4,5;1;10,11;6,7;2,3;12;8,9"},
		{"vb", "4,7;2;1;3;-;6,9,10,11,12;5,8"},
		{"u", "4,5;6,12;8;-;1,7;2,3,10,11;9"},
		{"m", "4,5;7,9;11;1,12;-;-;2,3,6,8,10"},
		{"c", "9;2,7;3,10,12;1,4,6;-;5;8,11"},
		{"b, t", "2,5;6,7,8,10;9;4,11;-;1,3;12"},
		{"d, vb", "12;-;1,2,4,9;10,11;3,6;7,8;5"},
	} {
		exec("DROP TABLE IF EXISTS kx")
		exec("CREATE TABLE kx LIKE k2")
		exec("ALTER TABLE kx PARTITION BY KEY (" + c.key + ") PARTITIONS 7")
		exec("INSERT INTO kx SELECT * FROM k2")
		if got := placed("kx", 7); got != c.want {
			t.Errorf("KEY (%s): %s, want %s", c.key, got, c.want)
		}
		// An equality on the column prunes to the row's partition.
		if !strings.Contains(c.key, ",") {
			if got := rowsOf("SELECT n FROM kx WHERE " + c.key + " = (SELECT " + c.key + " FROM k2 WHERE n = 5)"); got != "5" {
				t.Errorf("KEY (%s) equality: %q", c.key, got)
			}
		}
	}

	// KEY () hashes the whole primary key; LINEAR KEY, ALGORITHM = 1.
	exec("CREATE TABLE ka (id INT, d DATE, dt DATETIME(2), s VARCHAR(10) COLLATE utf8mb4_bin, b BIGINT UNSIGNED, PRIMARY KEY (id, d)) PARTITION BY KEY () PARTITIONS 5")
	exec("INSERT INTO ka VALUES (1, '2024-01-31', '2024-01-31 10:11:12.34', 'ab', 18446744073709551615), (2, '1999-12-31', '2000-02-29 00:00:00.00', 'ab  ', 7), (3, '2024-02-29', '1970-01-01 00:00:01.5', 'Zz', 0), (40, '1000-01-01', '1000-01-01 00:00:00', '', 123456789012), (-5, '2038-01-19', '9999-12-31 23:59:59.99', 'ü', 42)")
	placedIDs := func(table string) string {
		var out []string
		for p := 0; p < 5; p++ {
			got := rowsOf(fmt.Sprintf("SELECT GROUP_CONCAT(id ORDER BY id) FROM %s PARTITION (p%d)", table, p))
			if got == "" || got == "<nil>" {
				got = "-"
			}
			out = append(out, got)
		}
		return strings.Join(out, ";")
	}
	if got := placedIDs("ka"); got != "1,2;40;-;-5;3" {
		t.Errorf("KEY (): %s", got)
	}
	exec("CREATE TABLE kb SELECT * FROM ka")
	for _, c := range []struct{ by, want string }{
		{"LINEAR KEY (dt, s)", "-5,2,3;-;-;40;1"},
		{"KEY ALGORITHM = 1 (b)", "-;-5,3;40;-;1,2"},
		{"KEY (b)", "-;-5,3;40;-;1,2"},
	} {
		exec("ALTER TABLE kb PARTITION BY " + c.by + " PARTITIONS 5")
		if got := placedIDs("kb"); got != c.want {
			t.Errorf("%s: %s, want %s", c.by, got, c.want)
		}
	}

	// NULL goes where MySQL hashes it, and IS NULL reads that partition.
	exec("CREATE TABLE kn (a INT, b INT) PARTITION BY KEY (a) PARTITIONS 3")
	exec("INSERT INTO kn VALUES (NULL, 1), (5, 2), (NULL, 3)")
	for _, c := range []struct{ q, want string }{
		{"SELECT GROUP_CONCAT(b ORDER BY b) FROM kn PARTITION (p2)", "1,3"},
		{"SELECT GROUP_CONCAT(b ORDER BY b) FROM kn PARTITION (p0)", "2"},
		{"SELECT GROUP_CONCAT(b ORDER BY b) FROM kn WHERE a IS NULL", "1,3"},
		{"SELECT GROUP_CONCAT(b ORDER BY b) FROM kn WHERE a <=> NULL", "1,3"},
		{"SELECT GROUP_CONCAT(b ORDER BY b) FROM kn WHERE a = 5", "2"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
	// HASH's NULL partition too (|LLONG_MIN % n|).
	exec("CREATE TABLE hn (a INT, b INT) PARTITION BY HASH (a) PARTITIONS 3")
	exec("INSERT INTO hn VALUES (NULL, 1), (5, 2)")
	if got := rowsOf("SELECT b FROM hn WHERE a IS NULL"); got != "1" {
		t.Errorf("HASH IS NULL = %q", got)
	}
}
