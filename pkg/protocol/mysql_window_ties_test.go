package protocol

import "testing"

// MySQL sorts each window's rows with filesort (std::sort, unstable past
// 16 rows), and a statement's ORDER BY sorts the windowed rows whole
// again, so tied rows come out in filesort's order, not in table order.
// Results are MySQL 8.4's.
func TestMySQLWindowFilesortTies(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE wt1 (id INT PRIMARY KEY, g INT, x INT, s VARCHAR(5))")
	exec("INSERT INTO wt1 WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 40) SELECT n, IF(n % 7 = 0, NULL, n % 4), n * 3 % 11, CONCAT('s', n % 3) FROM r")
	exec("CREATE TABLE wt2 (id INT, g INT, x INT)")
	exec("INSERT INTO wt2 SELECT id % 13, g, x FROM wt1")
	for _, c := range []struct{ q, want string }{
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY g) FROM wt1", "35|1;28|2;7|3;21|4;14|5;40|6;36|7;32|8;24|9;20|10;16|11;12|12;4|13;8|14;13|15;1|16;37|17;33|18;29|19;5|20;25|21;9|22;17|23;6|24;26|25;38|26;18|27;30|28;22|29;10|30;34|31;2|32;31|33;11|34;39|35;15|36;3|37;19|38;27|39;23|40"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY g), ROW_NUMBER() OVER (ORDER BY x) FROM wt1", "22|29|1;33|18|2;11|34|3;26|25|4;15|36|5;37|17|6;4|13|7;8|14|8;30|28|9;19|38|10;12|12|11;23|40|12;1|16|13;34|31|14;16|11|15;38|26|16;27|39|17;5|20|18;31|33|19;9|22|20;20|10|21;2|32|22;13|15|23;24|9|24;35|1|25;39|35|26;28|2|27;6|24|28;17|23|29;10|30|30;32|8|31;21|4|32;25|21|33;36|7|34;3|37|35;14|5|36;18|27|37;29|19|38;40|6|39;7|3|40"},
		{"SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY x) FROM wt1 WHERE id <= 20", "14|1;7|2;4|1;8|2;12|3;16|4;20|5;1|1;5|2;9|3;13|4;17|5;2|1;6|2;10|3;18|4;11|1;15|2;19|3;3|4"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY g) FROM wt1 ORDER BY x", "22|29;33|18;11|34;26|25;15|36;37|17;4|13;8|14;30|28;19|38;12|12;23|40;1|16;34|31;16|11;38|26;27|39;5|20;31|33;9|22;20|10;2|32;13|15;24|9;35|1;39|35;28|2;6|24;17|23;10|30;32|8;21|4;25|21;36|7;3|37;14|5;18|27;29|19;40|6;7|3"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY g DESC) FROM wt1 ORDER BY x DESC LIMIT 10", "18|13;29|26;40|29;7|40;14|39;3|1;25|23;36|27;10|15;32|28"},
		{"SELECT id, RANK() OVER (ORDER BY s), LAG(id) OVER (ORDER BY s) FROM wt1 WHERE id <= 24", "24|1|;3|1|24;21|1|3;6|1|21;18|1|6;9|1|18;15|1|9;12|1|15;13|9|12;22|9|13;19|9|22;16|9|19;1|9|16;10|9|1;7|9|10;4|9|7;14|17|4;11|17|14;17|17|11;8|17|17;20|17|8;5|17|20;23|17|5;2|17|23"},
		{"SELECT id, ROW_NUMBER() OVER w, COUNT(*) OVER w FROM wt1 WINDOW w AS (ORDER BY g)", "35|1|5;28|2|5;7|3|5;21|4|5;14|5|5;40|6|14;36|7|14;32|8|14;24|9|14;20|10|14;16|11|14;12|12|14;4|13|14;8|14|14;13|15|23;1|16|23;37|17|23;33|18|23;29|19|23;5|20|23;25|21|23;9|22|23;17|23|23;6|24|32;26|25|32;38|26|32;18|27|32;30|28|32;22|29|32;10|30|32;34|31|32;2|32|32;31|33|40;11|34|40;39|35|40;15|36|40;3|37|40;19|38|40;27|39|40;23|40|40"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY g) FROM wt1 ORDER BY g", "28|2;7|3;21|4;14|5;35|1;20|10;8|14;4|13;12|12;16|11;24|9;32|8;36|7;40|6;25|21;17|23;9|22;5|20;33|18;37|17;1|16;13|15;29|19;10|30;2|32;34|31;22|29;30|28;18|27;38|26;26|25;6|24;31|33;11|34;39|35;15|36;3|37;19|38;27|39;23|40"},
		{"SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY x), SUM(x) OVER (ORDER BY id ROWS 1 PRECEDING) FROM wt2 ORDER BY id", "0|2|2|8;0|3|7|7;0|1|6|7;1||4|15;1|3|5|13;1|1|3|7;1|0|9|13;2||2|17;2|3|2|8;2|2|6|7;3|1|9|19;3|0|4|14;3|3|8|15;4|1|7|11;4|0|1|8;4|2|3|3;5|3|6|7;5|1|4|9;5|2|9|14;6|2|7|9;6|3|3|10;6|0|7|18;7|1|1|7;7||5|10;7|0|5|15;8|2|4|8;8||3|11;8|0|2|10;9||1|11;9|1|5|5;9|2|1|2;10|0|8|15;10|2|8|17;10|3|4|11;11|3|1|3;11|0|6|6;11|1|2|7;12|2|5|5;12|0|3|7;12|1|8|12"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}

// MySQL evaluates windows sorting alike (PARTITION BY keys, then ORDER BY
// keys) one after the other, a later one swapped next to the earlier
// and not sorted again (Window::reorder_and_eliminate_sorts), so the rows
// come out in the last evaluated window's order. Results are MySQL 8.4's.
func TestMySQLWindowReorder(t *testing.T) {
	exec, rowsOf, _ := partitionTestConn(t)
	exec("CREATE TABLE wr (id INT PRIMARY KEY, g INT, x INT, s VARCHAR(5), h INT)")
	exec("INSERT INTO wr WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 12) SELECT n, n % 3, n % 4, CHAR(65 + (n * 5) % 12), (n * 7) % 12 FROM r")
	exec("CREATE TABLE wt1 (id INT PRIMARY KEY, g INT, x INT, s VARCHAR(5))")
	exec("INSERT INTO wt1 WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 40) SELECT n, IF(n % 7 = 0, NULL, n % 4), n * 3 % 11, CONCAT('s', n % 3) FROM r")
	for _, c := range []struct{ q, want string }{
		{"SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY g) a, ROW_NUMBER() OVER (ORDER BY h) b, ROW_NUMBER() OVER (ORDER BY s) c, ROW_NUMBER() OVER (ORDER BY g) a2 FROM wr) t", "12;7;2;9;4;11;6;1;8;3;10;5"},
		{"SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY g) a, ROW_NUMBER() OVER (ORDER BY h) b, ROW_NUMBER() OVER (ORDER BY s) c, ROW_NUMBER() OVER (ORDER BY g) a2, ROW_NUMBER() OVER (ORDER BY g) a3 FROM wr) t", "12;5;10;3;8;1;6;11;4;9;2;7"},
		{"SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY g) a, ROW_NUMBER() OVER (ORDER BY h) b, ROW_NUMBER() OVER (ORDER BY s) c, ROW_NUMBER() OVER (ORDER BY h) b2, ROW_NUMBER() OVER (ORDER BY g) a2 FROM wr) t", "12;7;2;9;4;11;6;1;8;3;10;5"},
		{"SELECT id FROM (SELECT id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY x) a, ROW_NUMBER() OVER (ORDER BY h) b, ROW_NUMBER() OVER (ORDER BY g, x) a2 FROM wr) t", "12;7;2;9;4;11;6;1;8;3;10;5"},
		{"SELECT id FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY g, x) a, ROW_NUMBER() OVER (ORDER BY h) b, ROW_NUMBER() OVER (ORDER BY g) a2 FROM wr) t", "12;9;6;3;7;4;1;10;2;11;8;5"},
		{"SELECT id, ROW_NUMBER() OVER (ORDER BY g), ROW_NUMBER() OVER (ORDER BY x), ROW_NUMBER() OVER (ORDER BY g) FROM wt1 WHERE id <= 30", "22|20|1|20;11|28|2|28;15|27|3|27;26|19|4|19;4|6|5|6;19|25|6|25;30|18|7|18;8|7|8|7;23|26|9|26;12|10|10|10;1|17|11|17;16|8|12|8;27|29|13|29;5|15|14|15;20|5|15|5;9|14|16|14;2|24|17|24;13|13|18|13;24|9|19|9;17|12|20|12;6|23|21|23;28|2|22|2;10|22|23|22;21|1|24|1;3|30|25|30;25|11|26|11;14|4|27|4;18|21|28|21;29|16|29|16;7|3|30|3"},
	} {
		if got := rowsOf(c.q); got != c.want {
			t.Errorf("%s = %q, want %q", c.q, got, c.want)
		}
	}
}
