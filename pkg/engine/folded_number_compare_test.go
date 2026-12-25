package engine

import "testing"

// A case-insensitive text column compared with a number compares as
// numbers, unfolded: the UCA collations fold punctuation ('-2' to a
// weight and 2), which a strict UPDATE read as "Truncated incorrect
// DOUBLE value"; a date compared with it reads it as a date. Results
// are MySQL 8.4's.
func TestFoldedColumnComparedWithNumber(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE sc (id INT PRIMARY KEY, s VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, y INT, KEY ks (s))",
		"INSERT INTO sc VALUES (2, '-2', 0), (4, '3.5', 0), (5, ' 8 ', 0), (6, '-2.0', 0), (7, 'X9', 0)",
		"UPDATE sc SET y = s + 1 WHERE s < 12 AND id < 7",
		"CREATE TABLE jn (id INT PRIMARY KEY, n INT, d DECIMAL(5,1))",
		"INSERT INTO jn VALUES (1, -2, 3.5), (2, 8, -2.0)",
		"CREATE TABLE sd (id INT PRIMARY KEY, s VARCHAR(30) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO sd VALUES (1, '2024-01-02'), (2, '2024-1-2'), (3, '20240102'), (4, '2024-01-02 00:00:00'), (5, 'x')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT GROUP_CONCAT(y ORDER BY id) FROM sc":                                                                       "-1,4,9,-1,0",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sc WHERE s = -2":                                                         "2,6",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sc WHERE s IN (-2, 'x9')":                                                "2,6,7",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sc WHERE s NOT IN (-2, 'x9')":                                            "4,5",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sc WHERE s BETWEEN -3 AND 3.5":                                           "2,4,6,7",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sc WHERE s IN ('-2', 'x9')":                                              "2,7",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sc WHERE s BETWEEN '-' AND '3'":                                          "2,6",
		"SELECT FIELD(s, -2, 3.5), FIELD(s, 'x', -2), STRCMP(s, -2), INSTR(s, 2), FIND_IN_SET(-2, s) FROM sc WHERE id = 2": "1,2,0,2,1",
		"SELECT s IN (SELECT -2), s IN (SELECT 'x' UNION SELECT -2), s IN (SELECT 0) FROM sc WHERE id = 2":                 "true,true,false",
		"SELECT s IN (SELECT 'X9' UNION SELECT -2), LOCATE(3.5, s) FROM sc WHERE id = 4":                                   "false,1",
		"SELECT GROUP_CONCAT(sc.id, ':', jn.id ORDER BY sc.id, jn.id) FROM sc JOIN jn ON sc.s = jn.n":                      "2:1,5:2,6:1",
		"SELECT GROUP_CONCAT(sc.id, ':', jn.id ORDER BY sc.id, jn.id) FROM sc JOIN jn ON sc.s = jn.d":                      "2:2,4:1,6:2",
		// A date compares a folding text as a date, unfolded.
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sd WHERE s = DATE '2024-01-02'":                             "1,2,3,4",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sd WHERE s = CAST('2024-01-02' AS DATE)":                    "1,2,3,4",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM sd WHERE s BETWEEN DATE '2024-01-01' AND DATE '2024-01-03'": "1,2,3,4",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
