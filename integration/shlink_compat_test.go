package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ON DUPLICATE KEY UPDATE looked the conflicting row up with the row's
// value expressions as written: RAND() was evaluated again, and a fraction
// for an INT key column was compared unrounded, so the existing row was
// not found and the INSERT failed with 1062 (Shlink's orphan visit
// counter, `VALUES (:bot, RAND() * 100, 1) ON DUPLICATE KEY UPDATE count =
// count + 1`, failed on most visits). Expected values are MySQL 8.4's.
func TestUpsertUsesStoredValues(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE ovc (id INT AUTO_INCREMENT PRIMARY KEY, potential_bot TINYINT(1) NOT NULL, slot_id INT NOT NULL, count BIGINT NOT NULL DEFAULT 1, UNIQUE KEY UQ_slot (potential_bot, slot_id))",
		"INSERT INTO ovc (potential_bot, slot_id, count) VALUES (0, 4.2, 1) ON DUPLICATE KEY UPDATE count = count + 1",
		"INSERT INTO ovc (potential_bot, slot_id, count) VALUES (0, 3.7, 1) ON DUPLICATE KEY UPDATE count = count + VALUES(slot_id)",
		"INSERT INTO ovc (potential_bot, slot_id, count) VALUES (0, 9/2, 1) ON DUPLICATE KEY UPDATE count = count + 100",
		"INSERT INTO ovc (potential_bot, slot_id, count) VALUES (1, 2.5, 7) AS n ON DUPLICATE KEY UPDATE count = n.count",
		"INSERT INTO ovc (potential_bot, slot_id, count) VALUES (1, 3.4, 9) AS n ON DUPLICATE KEY UPDATE count = n.slot_id",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	if got, want := rowsToStr(t, db, ctx, "SELECT potential_bot, slot_id, count FROM ovc ORDER BY 1, 2"), "0|4|5;0|5|1;1|3|3"; got != want {
		t.Fatalf("got %s, want %s", got, want)
	}

	// A placeholder holding a fraction, and RAND(): 300 increments over at
	// most 10 slots never fail and are all counted.
	if _, err := db.Exec(ctx, "INSERT INTO ovc (potential_bot, slot_id, count) VALUES (0, ?, 1) ON DUPLICATE KEY UPDATE count = count + 1", 4.4); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE slots (bot INT NOT NULL, slot INT NOT NULL, n BIGINT NOT NULL, PRIMARY KEY (bot, slot))"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 300; i++ {
		if _, err := db.Exec(ctx, "INSERT INTO slots (bot, slot, n) VALUES (?, RAND() * 10, 1) ON DUPLICATE KEY UPDATE n = n + 1", i%2); err != nil {
			t.Fatalf("increment %d: %v", i, err)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT SUM(n), IF(COUNT(*) <= 22, 1, 0) FROM slots"); got != "300|1" {
		t.Fatalf("slots: %s", got)
	}
	if got := rowsToStr(t, db, ctx, "SELECT count FROM ovc WHERE potential_bot = 0 AND slot_id = 4"); got != "6" {
		t.Fatalf("placeholder fraction: count %s, want 6", got)
	}
}

// `DEFAULT NULL COLLATE x` gives the column collation x (Doctrine writes
// the COLLATE after the default). The parser took it as part of the
// default: the column kept the table's collation and information_schema
// reported the default as "NULL COLLATE x". Expected values are MySQL
// 8.4's.
func TestDefaultFollowedByCollate(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	if _, err := db.Exec(ctx, "CREATE TABLE dc (id INT PRIMARY KEY, t VARCHAR(20) DEFAULT NULL COLLATE `utf8mb4_unicode_ci`, u VARCHAR(20) DEFAULT 'x' COLLATE utf8mb4_bin NOT NULL, v TEXT DEFAULT NULL COLLATE utf8mb4_general_ci) DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"); err != nil {
		t.Fatal(err)
	}
	got := rowsToStr(t, db, ctx, "SELECT COLUMN_NAME, COLUMN_DEFAULT, COLLATION_NAME, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'dc' ORDER BY ORDINAL_POSITION")
	want := "id|NULL|NULL|NO;t|NULL|utf8mb4_unicode_ci|YES;u|x|utf8mb4_bin|NO;v|NULL|utf8mb4_general_ci|YES"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if _, err := db.Exec(ctx, "INSERT INTO dc (id, t) VALUES (1, 'ABC')"); err != nil {
		t.Fatal(err)
	}
	// t compares case-insensitively, u byte-wise.
	if got := rowsToStr(t, db, ctx, "SELECT id, u FROM dc WHERE t = 'abc' AND u <> 'X'"); got != "1|x" {
		t.Fatalf("collations not applied: %s", got)
	}
}

// HAVING may name a grouped column the SELECT list leaves out. The result
// row was evaluated with the table's columns, so such a name read the
// value at the table column's position in the result row: `SELECT
// COUNT(*) ... GROUP BY id HAVING id > 1` returned no rows, and a column
// past the end of the result failed with "Unknown column" (Shlink's
// domain list, a LEFT JOIN grouped by the domain's columns). Expected
// values are MySQL 8.4's.
func TestHavingOnGroupedColumnsOutsideSelect(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE hg (id INT PRIMARY KEY, a TEXT, b INT)",
		"CREATE TABLE hs (id INT PRIMARY KEY, gid INT)",
		"INSERT INTO hg VALUES (1,NULL,5),(2,'x',6),(3,'y',NULL),(4,'X',6)",
		"INSERT INTO hs VALUES (1,1),(2,1),(3,2),(4,9)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT COUNT(*) FROM hg GROUP BY id HAVING id > 1 ORDER BY 1", "1;1;1"},
		{"SELECT id FROM hg GROUP BY id, a HAVING a IS NULL", "1"},
		{"SELECT COUNT(*) AS n FROM hg GROUP BY b HAVING b > 5", "2"},
		{"SELECT id FROM hg h GROUP BY h.id, h.b HAVING h.b > 5 ORDER BY id", "2;4"},
		{"SELECT b, SUM(id) AS s FROM hg GROUP BY b HAVING s > 3 ORDER BY b", "6|6"},
		{"SELECT id, b FROM hg GROUP BY id, b HAVING b > 5 ORDER BY id", "2|6;4|6"},
		{"SELECT COUNT(*) FROM hg HAVING COUNT(*) > 3", "4"},
		{"SELECT d.id FROM hg d LEFT JOIN hs s ON s.gid = d.id GROUP BY d.id, d.a HAVING COUNT(s.id) > 0 OR d.a IS NOT NULL ORDER BY d.id", "1;2;3;4"},
		{"SELECT d.id, COUNT(s.id) FROM hg d LEFT JOIN hs s ON s.gid = d.id GROUP BY d.id, d.b HAVING d.b = 6 ORDER BY d.id", "2|1;4|0"},
		{"SELECT COUNT(*) FROM hg d JOIN hs s ON s.gid = d.id GROUP BY d.id HAVING d.id = 1", "2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}
