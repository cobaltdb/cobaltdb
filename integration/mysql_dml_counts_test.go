package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TRUNCATE did not restart AUTO_INCREMENT, and ON DUPLICATE KEY UPDATE
// reported 1 affected row for a row it updated (MySQL reports 2, which
// clients use to tell an update from an insert). Expected values are
// MySQL 8.4's.
func TestTruncateAndUpsertCounts(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "k.db")} {
		db, err := engine.Open(path, nil)
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		mustExec(t, db, ctx, "CREATE TABLE k (id INT AUTO_INCREMENT PRIMARY KEY, code VARCHAR(5) UNIQUE, qty INT)")
		mustExec(t, db, ctx, "INSERT INTO k (code, qty) VALUES ('a', 1), ('b', 2)")

		r, err := db.Exec(ctx, "INSERT INTO k (code, qty) VALUES ('a', 5), ('d', 4) ON DUPLICATE KEY UPDATE qty = qty + VALUES(qty)")
		if err != nil {
			t.Fatal(err)
		}
		if r.RowsAffected != 3 {
			t.Errorf("%s: ON DUPLICATE KEY UPDATE affected %d rows, want 3 (2 for the update, 1 for the insert)", path, r.RowsAffected)
		}
		r, err = db.Exec(ctx, "INSERT INTO k (code, qty) VALUES ('b', 5) ON CONFLICT (code) DO UPDATE SET qty = 0")
		if err != nil {
			t.Fatal(err)
		}
		if r.RowsAffected != 1 {
			t.Errorf("%s: ON CONFLICT DO UPDATE affected %d rows, want 1 (PostgreSQL's count)", path, r.RowsAffected)
		}

		mustExec(t, db, ctx, "TRUNCATE TABLE k")
		mustExec(t, db, ctx, "INSERT INTO k (code) VALUES ('z')")
		if got := rowsToStr(t, db, ctx, "SELECT id, code FROM k"); got != "1|z" {
			t.Errorf("%s: after TRUNCATE: %q, want 1|z", path, got)
		}
		mustExec(t, db, ctx, "CREATE TABLE nk (c VARCHAR(5))")
		mustExec(t, db, ctx, "INSERT INTO nk VALUES ('a'), ('b')")
		mustExec(t, db, ctx, "TRUNCATE nk")
		mustExec(t, db, ctx, "INSERT INTO nk VALUES ('c')")
		if got := rowsToStr(t, db, ctx, "SELECT c FROM nk"); got != "c" {
			t.Errorf("%s: keyless table after TRUNCATE: %q, want c", path, got)
		}
		_ = db.Close()
	}
}

// REPLACE reported only the rows it inserted; MySQL reports deleted plus
// inserted rows, so a replaced row counts 2 (and a row conflicting with
// two existing rows counts 3). Expected values are MySQL 8.4's.
func TestReplaceAffectedRows(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "r.db")} {
		for _, inTxn := range []bool{false, true} {
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			mustExec(t, db, ctx, "DROP TABLE IF EXISTS r")
			mustExec(t, db, ctx, "CREATE TABLE r (id INT PRIMARY KEY, code VARCHAR(5) UNIQUE, qty INT)")
			mustExec(t, db, ctx, "INSERT INTO r VALUES (1, 'a', 1), (2, 'b', 2)")
			if inTxn {
				mustExec(t, db, ctx, "BEGIN")
			}
			for _, tc := range []struct {
				sql  string
				want int64
			}{
				{"REPLACE INTO r VALUES (3, 'c', 3)", 1},
				{"REPLACE INTO r VALUES (1, 'aa', 5)", 2},
				{"REPLACE INTO r VALUES (9, 'b', 6)", 2},
				{"REPLACE INTO r VALUES (1, 'c', 7)", 3},
			} {
				r, err := db.Exec(ctx, tc.sql)
				if err != nil {
					t.Fatalf("%s: %v", tc.sql, err)
				}
				if r.RowsAffected != tc.want {
					t.Errorf("%s (txn=%v): %s affected %d rows, want %d", path, inTxn, tc.sql, r.RowsAffected, tc.want)
				}
			}
			if inTxn {
				mustExec(t, db, ctx, "COMMIT")
			}
			if got := rowsToStr(t, db, ctx, "SELECT id, code, qty FROM r ORDER BY id"); got != "1|c|7;9|b|6" {
				t.Errorf("%s (txn=%v): rows %q", path, inTxn, got)
			}
			_ = db.Close()
		}
	}
}

// GROUP_CONCAT(DISTINCT x) listed the values in scan order; MySQL collects
// them in a sorted set.
func TestGroupConcatDistinctIsSorted(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE gc (id INT PRIMARY KEY, g INT, n INT, v TEXT)")
	mustExec(t, db, ctx, "INSERT INTO gc VALUES (1, 1, 6, 'z'), (2, 1, 0, 'a'), (3, 2, 10, 'm'), (4, 1, 4, 'z'), (5, 2, 9, 'm')")
	for _, tc := range []struct{ sql, want string }{
		{"SELECT GROUP_CONCAT(DISTINCT n) FROM gc", "0,4,6,9,10"},
		{"SELECT g, GROUP_CONCAT(DISTINCT v) FROM gc GROUP BY g ORDER BY g", "1|a,z;2|m"},
		{"SELECT GROUP_CONCAT(DISTINCT v SEPARATOR '|') FROM gc", "a|m|z"},
		{"SELECT GROUP_CONCAT(DISTINCT v ORDER BY v DESC) FROM gc", "z,m,a"},
		{"SELECT GROUP_CONCAT(v) FROM gc", "z,a,m,z,m"},
		{"SELECT GROUP_CONCAT(DISTINCT n) FROM (SELECT n FROM gc) d", "0,4,6,9,10"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}

// Integer arithmetic past BIGINT became an inexact float64
// (9223372036854775807 + 1 = 9223372036854776000); MySQL fails with 1690.
// An invalid ENUM value and a negative UNSIGNED value failed as CHECK
// constraints (3819); MySQL reports 1265 and 1264.
func TestBigintOverflowAndTypeCheckErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"SELECT 9223372036854775807 + 1",
		"SELECT -9223372036854775807 - 2",
		"SELECT 4611686018427387904 * 2",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), "BIGINT value is out of range") {
			t.Errorf("%s: err %v, want BIGINT out of range", q, err)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT 9223372036854775806 + 1, 1e15 * 1e15"); got != "9223372036854775807|1e+30" {
		t.Errorf("in-range results: %q", got)
	}

	mustExec(t, db, ctx, "CREATE TABLE et (id INT PRIMARY KEY, s ENUM('a','b'), u INT UNSIGNED, c INT CHECK (c > 0), s2 ENUM('x','y') CHECK (s2 <> 'y'))")
	for _, tc := range []struct{ sql, want string }{
		{"INSERT INTO et VALUES (1, 'z', 1, 1, 'x')", "Data truncated for column 's'"},
		{"INSERT INTO et VALUES (2, 'a', -1, 1, 'x')", "Out of range value for column 'u'"},
		{"INSERT INTO et VALUES (3, 'a', 1, 0, 'x')", "CHECK constraint failed"},
		{"INSERT INTO et VALUES (4, 'a', 1, 1, 'y')", "CHECK constraint failed"},
	} {
		if _, err := db.Exec(ctx, tc.sql); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err %v, want %q", tc.sql, err, tc.want)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO et VALUES (6, NULL, NULL, NULL, NULL)")
	if _, err := db.Exec(ctx, "UPDATE et SET s = 'q'"); err == nil || !strings.Contains(err.Error(), "Data truncated for column 's'") {
		t.Errorf("UPDATE to an invalid ENUM value: %v", err)
	}
}

// Arithmetic on a string that is not a number failed ("cannot add
// non-numeric values"); MySQL uses the number the string starts with
// ('12abc' + 1 is 13, 'abc' + 0 is 0). Expected values are MySQL 8.4's.
func TestArithmeticOnNumericPrefixStrings(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	got := rowsToStr(t, db, ctx, "SELECT 'abc' + 0, '12abc' + 1, '  7' + 1, '1e2' + 0, '3.5x' * 2, '-4' - 1, 'x' * 3, 10 / '4abc', 'z' % 3, '.5' + 1, 7 % '3x'")
	if got != "0|13|8|100|7|-5|0|2.5|0|1.5|1" {
		t.Errorf("got %s", got)
	}
	mustExec(t, db, ctx, "CREATE TABLE ns (id INT PRIMARY KEY, code VARCHAR(10), n INT)")
	mustExec(t, db, ctx, "INSERT INTO ns VALUES (1, '42kg', 1), (2, 'none', 2)")
	if got := rowsToStr(t, db, ctx, "SELECT id, code + 0 FROM ns ORDER BY id"); got != "1|42;2|0" {
		t.Errorf("column arithmetic: %s", got)
	}
	// Storing a non-number into an INTEGER column still fails (strict mode).
	if _, err := db.Exec(ctx, "INSERT INTO ns VALUES (3, 'x', 'abc')"); err == nil {
		t.Error("INSERT of 'abc' into an INTEGER column succeeded")
	}
}
