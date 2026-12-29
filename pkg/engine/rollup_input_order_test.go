package engine

import "testing"

// MySQL groups WITH ROLLUP (and JSON_ARRAYAGG) by sorting the rows on
// the whole GROUP BY list, reading them through the index a WHERE
// equality looks up or a covering index, and builds a rollup row from
// the last group of the level below (a kept case-insensitive group
// column's spelling, ANY_VALUE). Expected values are MySQL 8.4's.
func TestRollupInputOrderMatchesMySQL(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE ga (id INT PRIMARY KEY, g INT, h VARCHAR(5), d DECIMAL(7,3), f DOUBLE, t DATETIME, dt DATE, tm TIME, e ENUM('x','y','z'), u BIGINT UNSIGNED, b TINYINT, KEY kg (g)) COLLATE utf8mb4_0900_ai_ci", "INSERT INTO ga VALUES (1, 3, '', 10.125, 1e-3, '2024-02-29 12:30:00.5', '1999-12-31', '838:59:59', 'x', 18446744073709551615, 0), (2, 3, 'a', 0, 1e-3, '2024-01-01 00:00:00', '1999-12-31', '838:59:59', 'y', 18446744073709551615, 0), (3, 1, '', 10.125, 7, '2024-01-01 00:00:00', '1999-12-31', '00:00:00.25', 'y', 7, 127), (4, 3, 'b', NULL, NULL, NULL, '2024-01-01', '-01:00:00', 'z', NULL, 127), (5, NULL, 'a', 1.5, -1e3, '2023-12-31 23:59:59', NULL, '-01:00:00', 'z', 9223372036854775808, 0), (6, 2, 'b ', 0, 0.5, NULL, '2024-01-01', '00:00:00.25', 'y', 0, 127), (7, 1, NULL, 0, 0.5, '2024-01-01 00:00:00', NULL, '-01:00:00', NULL, 9223372036854775808, NULL), (8, 2, 'a', 99.999, 2.25, NULL, '1999-12-31', '00:00:00.25', 'x', 18446744073709551615, NULL), (9, NULL, 'b ', 3.333, 7, NULL, '2024-02-29', '-01:00:00', 'y', 7, -128), (10, 2, 'b ', 1.5, 7, '2024-02-29 12:30:00.5', NULL, NULL, 'x', 7, -128), (11, NULL, 'A', -2.25, 2.25, '2024-01-01 00:00:00', '1999-12-31', '-01:00:00', 'z', 18446744073709551615, 0), (12, NULL, NULL, 10.125, -1e3, '2023-12-31 23:59:59', NULL, '00:00:00.25', 'y', 18446744073709551615, NULL), (13, 3, NULL, 99.999, -1e3, '2024-02-29 12:30:00.5', NULL, '-01:00:00', 'x', 18446744073709551615, -128), (14, 3, 'b ', 0, 7, '2023-12-31 23:59:59', '1999-12-31', '10:30:00', 'z', 0, 127), (15, 3, 'A', 10.125, -1e3, '2024-02-29 12:30:00.5', '2024-02-29', '10:30:00', 'x', 0, -128), (16, 1, 'b', -2.25, NULL, '2023-12-31 23:59:59', '2024-01-01', '838:59:59', 'y', 9223372036854775808, NULL), (17, 2, 'a', NULL, 0.5, NULL, '2024-01-01', '-01:00:00', 'x', 0, -128), (18, 3, 'b ', 0, 7, '2023-12-31 23:59:59', NULL, '838:59:59', 'x', 9223372036854775808, -128), (19, 1, 'b ', 10.125, 7, NULL, '2024-02-29', NULL, 'x', 7, NULL), (20, NULL, 'A', NULL, 7, '2024-02-29 12:30:00.5', NULL, '838:59:59', 'x', 9223372036854775808, 1), (21, NULL, '', -2.25, 2.25, '2024-01-01 00:00:00', '2024-02-29', NULL, NULL, 0, 0), (22, 2, 'b ', NULL, 2.25, '2024-01-01 00:00:00', NULL, NULL, 'x', 0, -128), (23, 1, 'A', NULL, 0.5, '2024-02-29 12:30:00.5', '1999-12-31', '10:30:00', NULL, 9223372036854775808, 127), (24, 3, 'A', 0, 1e-3, NULL, NULL, '-01:00:00', 'y', 9223372036854775808, 1)")
	for _, c := range []struct{ q, want string }{
		{"SELECT g, b, GROUP_CONCAT(id SEPARATOR '/') FROM ga WHERE g > 1 GROUP BY g, b WITH ROLLUP", "2,<nil>,8 2,-128,10/17/22 2,127,6 2,<nil>,8/10/17/22/6 3,-128,13/15/18 3,0,1/2 3,1,24 3,127,4/14 3,<nil>,13/15/18/1/2/24/4/14 <nil>,<nil>,8/10/17/22/6/13/15/18/1/2/24/4/14"},
		{"SELECT h, ANY_VALUE(id) FROM ga WHERE h IN ('a','b ') GROUP BY h, b WITH ROLLUP", "a,8 A,15 a,2 A,20 A,23 A,23 b ,19 b ,9 b ,6 b ,6 <nil>,6"},
		{"SELECT g, b, VARIANCE(t) FROM ga WHERE g = 1 GROUP BY g, b WITH ROLLUP", "1,<nil>,1.9668178535754162e+19 1,127,4.1038758463115e+15 1,<nil>,1.4896264407089404e+19 <nil>,<nil>,1.4896264407089404e+19"},
		{"SELECT g % 2, GROUP_CONCAT(id SEPARATOR '/') FROM ga GROUP BY g % 2 WITH ROLLUP", "<nil>,9/11/12/20/21/5 0,8/22/17/10/6 1,23/19/16/7/3/1/2/4/13/14/15/18/24 <nil>,9/11/12/20/21/5/8/22/17/10/6/23/19/16/7/3/1/2/4/13/14/15/18/24"},
		{"SELECT b, JSON_ARRAYAGG(id) FROM ga WHERE g = 3 GROUP BY b", "-128,[13, 15, 18] 0,[1, 2] 1,[24] 127,[4, 14]"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
