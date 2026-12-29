package engine

import "testing"

// TestFilesortTiesMatchMySQL pins the order MySQL 8.4's filesort leaves
// rows with equal sort keys in: std::sort for up to 100 rows (or a
// nth_element pass first under a LIMIT), a stable sort past 100 rows of
// fixed-length keys, and the bounded queue for a LIMIT under a third of
// the estimated rows (the rows of a primary key range when the WHERE
// bounds the key), and a sort-based GROUP BY's rows meet their groups in
// that sort's order. The answers are MySQL 8.4's.
func TestFilesortTiesMatchMySQL(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE fst (id INT PRIMARY KEY, k INT, s VARCHAR(4) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO fst WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 60) SELECT n, (n * 7) % 3, ELT(1 + n % 4, 'a', 'A', 'b', 'B') FROM r",
		"CREATE TABLE fsb (id INT PRIMARY KEY, k INT)",
		"INSERT INTO fsb WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 101) SELECT n, (n * 7) % 3 FROM r",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT id FROM fst ORDER BY k":                       "60 30 33 27 36 24 39 21 42 18 45 15 48 12 51 3 9 54 57 6 31 49 34 58 37 55 40 43 52 46 22 13 16 10 19 7 25 4 28 1 56 5 2 8 53 11 59 50 14 47 17 44 20 41 23 38 26 35 29 32",
		"SELECT id FROM fst ORDER BY k LIMIT 5":               "15 9 3 60 12",
		"SELECT id FROM fst ORDER BY k DESC LIMIT 30":         "2 32 29 35 26 38 23 41 20 44 17 47 14 50 11 59 53 8 5 56 31 49 34 58 37 55 40 43 52 46",
		"SELECT id FROM fst ORDER BY s LIMIT 4, 6":            "5 17 16 8 9 13",
		"SELECT id FROM fst WHERE id > 40 ORDER BY k LIMIT 3": "48 42 60",
		"SELECT id FROM fst WHERE k > 0 ORDER BY s, k":        "25 49 40 37 52 28 16 13 1 4 56 44 41 5 32 29 8 53 20 17 55 31 22 34 7 19 43 10 46 58 59 50 47 38 35 26 23 14 11 2",
		"SELECT id FROM fsb WHERE id <= 100 ORDER BY k":       "42 84 21 81 24 78 60 27 75 45 30 72 33 69 63 36 66 39 93 51 3 99 6 96 54 9 18 48 12 90 15 87 57 55 61 58 52 76 64 67 70 73 100 79 82 85 88 91 94 97 1 19 31 16 34 13 28 37 10 40 25 43 7 46 4 49 22 11 17 83 20 86 14 89 26 92 8 95 5 98 2 35 53 47 56 44 59 41 62 38 65 80 68 32 71 29 74 50 77 23",
		// A sort-based grouping meets each group's rows in the sort's
		// order; MIN/MAX(DISTINCT) groups in a temporary table.
		"SELECT s, GROUP_CONCAT(id) FROM fst GROUP BY s":                                  "a,32,20,49,24,25,48,28,29,1,21,33,45,44,36,37,40,41,13,57,8,9,56,52,5,12,4,53,16,17,60 b,46,43,42,59,58,55,47,54,50,31,51,19,2,3,6,7,10,11,14,15,18,39,22,23,26,27,30,34,35,38",
		"SELECT k, COUNT(DISTINCT s), GROUP_CONCAT(id) FROM fst WHERE id > 30 GROUP BY k": "0,2,60,33,57,36,54,39,51,42,48,45 1,2,46,58,55,52,49,31,43,40,37,34 2,2,47,44,50,41,53,38,56,35,59,32",
		"SELECT s, MAX(DISTINCT k) FROM fst GROUP BY s":                                   "A,2 b,2",
		// Grouped rows are sorted as MySQL's temporary table hands them
		// over (a LIMIT takes the bounded queue: its estimate is
		// unknown), and an ORDER BY of leading GROUP BY columns sorts by
		// all of them.
		"SELECT id % 20 AS g, COUNT(*) FROM fst GROUP BY g ORDER BY COUNT(*)":         "11,3 0,3 19,3 18,3 17,3 16,3 15,3 14,3 13,3 12,3 1,3 10,3 9,3 8,3 7,3 6,3 5,3 4,3 3,3 2,3",
		"SELECT id % 20 AS g, COUNT(*) FROM fst GROUP BY g ORDER BY COUNT(*) LIMIT 4": "1,3 2,3 3,3 4,3",
		"SELECT s, k, COUNT(*) FROM fst GROUP BY s, k ORDER BY s DESC":                "B,0,10 B,1,10 b,2,10 A,0,10 A,1,10 A,2,10",
		"SELECT k, s, MAX(id) FROM fst GROUP BY k, s ORDER BY k LIMIT 3":              "0,A,60 0,B,54 1,A,52",
		"SELECT id FROM fsb ORDER BY k":                                               "3 6 9 12 15 18 21 24 27 30 33 36 39 42 45 48 51 54 57 60 63 66 69 72 75 78 81 84 87 90 93 96 99 1 4 7 10 13 16 19 22 25 28 31 34 37 40 43 46 49 52 55 58 61 64 67 70 73 76 79 82 85 88 91 94 97 100 2 5 8 11 14 17 20 23 26 29 32 35 38 41 44 47 50 53 56 59 62 65 68 71 74 77 80 83 86 89 92 95 98 101",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}

// MySQL sorts a TEXT key like a VARCHAR one (std::sort past 16 rows,
// nth_element under a LIMIT) but takes no bounded queue for a sort record
// holding a TEXT or BLOB column, as key or as a column read; a primary
// key <> v reads the ranges around v. The answers are MySQL 8.4's.
func TestFilesortTiesTextKeysMatchMySQL(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE fsx (id INT PRIMARY KEY, t TEXT COLLATE utf8mb4_0900_ai_ci, c VARCHAR(4) COLLATE utf8mb4_0900_ai_ci)",
		"INSERT INTO fsx WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 40) SELECT n, ELT(1 + (n * 7) % 4, NULL, 'a', 'b', 'A'), ELT(1 + (n * 5) % 3, NULL, 'b', 'a') FROM r")
	for q, want := range map[string]string{
		"SELECT id FROM fsx ORDER BY t LIMIT 3":               "12 28 16",
		"SELECT id FROM fsx ORDER BY t LIMIT 13":              "40 20 24 16 28 12 32 36 4 8 25 21 23",
		"SELECT id FROM fsx ORDER BY t":                       "40 20 24 16 28 12 32 8 36 4 33 35 31 29 37 27 25 39 23 21 1 19 3 17 15 5 13 11 7 9 2 38 6 34 10 30 14 26 18 22",
		"SELECT id FROM fsx ORDER BY c LIMIT 5":               "15 9 3 12 6",
		"SELECT id, t FROM fsx ORDER BY c LIMIT 5":            "30,b 33,A 18,b 12,<nil> 9,A",
		"SELECT id FROM fsx WHERE id <> 5 ORDER BY t LIMIT 1": "12",
		"SELECT id FROM fsx WHERE id <> 7 ORDER BY c LIMIT 2": "6 3",
		// An ORDER BY of constants (a literal, or a literal select item
		// by position or alias) is dropped: rows come in scan order.
		"SELECT 'x' AS k, id FROM fsx WHERE id > 30 ORDER BY 1 LIMIT 3": "x,31 x,32 x,33",
		"SELECT id FROM fsx WHERE id > 34 ORDER BY 'z', 2 + 2":          "35 36 37 38 39 40",
		"SELECT 'x' AS k, id FROM fsx WHERE id > 30 ORDER BY k LIMIT 2": "x,31 x,32",
		"SELECT '' AS k, t FROM fsx WHERE id < 5 ORDER BY 1 LIMIT 1":    ",A",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
