package engine

import "testing"

// A text column joined with a DATE/DATETIME column, or compared with a
// temporal function or subquery, compares as a date:
// the hash join keyed the texts as written, so '2024-1-2' and
// '20240102' joined nothing, and a DATE reads another column's text by
// its date only. Results are MySQL 8.4's.
func TestTextColumnJoinedWithDateColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE ja (id INT PRIMARY KEY, s VARCHAR(30))",
		"CREATE TABLE jb (id INT PRIMARY KEY, t DATE, dt DATETIME, ts DATETIME(3))",
		"INSERT INTO ja VALUES (6, '2024-01-02'), (8, '2024-1-2'), (9, '20240102'), (10, '2024-01-02 00:00:00'), (11, ' 2024-01-02'), (12, 'x'), " +
			"(13, '2024-01-02 10:11:12'), (14, '2024-01-02 10:11:12.5'), (15, NULL), (17, '20240102101112'), (18, '240102')",
		"INSERT INTO jb VALUES (1, '2024-01-02', '2024-01-02 00:00:00', '2024-01-02 10:11:12.500'), (2, NULL, '2024-01-02 10:11:12', '2024-01-02 00:00:00')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT GROUP_CONCAT(ja.id, ':', jb.id ORDER BY ja.id, jb.id) FROM ja JOIN jb ON ja.s = jb.t":                                                  "6:1,8:1,9:1,10:1,11:1,13:1,14:1,17:1,18:1",
		"SELECT GROUP_CONCAT(ja.id, ':', jb.id ORDER BY ja.id, jb.id) FROM ja JOIN jb ON ja.s = jb.t OR ja.id < 0":                                     "6:1,8:1,9:1,10:1,11:1,13:1,14:1,17:1,18:1",
		"SELECT GROUP_CONCAT(ja.id, ':', jb.id ORDER BY ja.id, jb.id) FROM ja JOIN jb ON ja.s = jb.dt":                                                 "6:1,8:1,9:1,10:1,11:1,13:2,17:2,18:1",
		"SELECT GROUP_CONCAT(ja.id, ':', jb.id ORDER BY ja.id, jb.id) FROM ja JOIN jb ON jb.ts = ja.s":                                                 "6:2,8:2,9:2,10:2,11:2,14:1,18:2",
		"SELECT GROUP_CONCAT(ja.id, ':', IFNULL(jb.id, '-') ORDER BY ja.id, jb.id) FROM ja LEFT JOIN jb ON ja.s = jb.t AND jb.id = 1 WHERE ja.id > 11": "12:-,13:1,14:1,15:-,17:1,18:1",
		// Temporal functions, interval arithmetic and scalar or IN
		// subqueries of a DATE read a text as a date too.
		"SELECT '2024-1-2' = DATE('2024-01-02'), '2024-1-2' = DATE '2024-01-01' + INTERVAL 1 DAY, '20240102' = STR_TO_DATE('2024-01-02', '%Y-%m-%d'), '2024-1-2' = MAKEDATE(2024, 2)": "true,true,true,true",
		"SELECT '2024-1-2' = (SELECT t FROM jb WHERE id = 1), (SELECT MAX(t) FROM jb) = '2024-1-2', (SELECT t FROM jb WHERE id = 1) = 20240102, '2024-1-2' IN (SELECT t FROM jb)":     "true,true,true,true",
		"SELECT GROUP_CONCAT(id ORDER BY id) FROM ja WHERE s IN (SELECT t FROM jb)":                                                                                                   "6,8,9,10,11,13,14,17,18",
		// TIME values still compare as texts, as in MySQL.
		"SELECT '10:0:0' = TIME('10:00:00')": "false",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
}
