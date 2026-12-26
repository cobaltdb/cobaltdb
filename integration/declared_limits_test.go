package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Columns now remember their declared type, so writes get the limits
// MySQL's strict mode applies, where they used to be stored as given:
// VARCHAR(n)/CHAR(n) length in characters (MySQL error 1406 over the
// protocol), TINYINT/SMALLINT/MEDIUMINT ranges, signed and UNSIGNED (1264),
// and DECIMAL(p,s) rounding to s decimals with at most p-s integer digits.
// INT and INTEGER keep the 64-bit range of the engine's integer type.
func TestDeclaredColumnLimits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE lim (id INT PRIMARY KEY, code VARCHAR(5), flag CHAR(2),
		t TINYINT, tu TINYINT UNSIGNED, s SMALLINT, m MEDIUMINT UNSIGNED, i BIGINT, big BIGINT, price DECIMAL(5,2))`); err != nil {
		t.Fatal(err)
	}
	ok := []string{
		"INSERT INTO lim (id, code) VALUES (1, 'abcde')",
		"INSERT INTO lim (id, code) VALUES (2, 'çğüşö')", // 5 characters, 10 bytes
		"INSERT INTO lim (id, t, tu, s, m) VALUES (3, -128, 255, 32767, 16777215)",
		"INSERT INTO lim (id, i, big) VALUES (4, 9223372036854775807, -9223372036854775808)",
		"INSERT INTO lim (id, price) VALUES (5, 123.456)",
		"INSERT INTO lim (id, price) VALUES (6, 1.005)",
		"INSERT INTO lim (id, price) VALUES (7, -1.005)",
		"INSERT INTO lim (id, price) VALUES (8, 999.99)",
		"INSERT INTO lim (id, price) VALUES (9, '12.5')",
	}
	for _, s := range ok {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Errorf("%s: %v", s, err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"INSERT INTO lim (id, code) VALUES (20, 'abcdef')", "data too long"},
		{"INSERT INTO lim (id, flag) VALUES (21, 'abc')", "data too long"},
		{"INSERT INTO lim (id, t) VALUES (22, 128)", "out of range"},
		{"INSERT INTO lim (id, tu) VALUES (23, 256)", "out of range"},
		{"INSERT INTO lim (id, tu) VALUES (24, -1)", ""}, // UNSIGNED: an error either way
		{"INSERT INTO lim (id, s) VALUES (25, -32769)", "out of range"},
		{"INSERT INTO lim (id, price) VALUES (26, 999.995)", "out of range"}, // rounds to 1000.00
		{"INSERT INTO lim (id, price) VALUES (27, 1000)", "out of range"},
		{"UPDATE lim SET code = 'toolong' WHERE id = 1", "data too long"},
		{"UPDATE lim SET t = t - 1 WHERE id = 3", "out of range"},
	} {
		_, err := db.Exec(ctx, c.sql)
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), c.want) {
			t.Errorf("%s: %v, want an error containing %q", c.sql, err, c.want)
		}
	}
	for q, want := range map[string]string{
		"SELECT price FROM lim WHERE id = 5": "123.46",
		"SELECT price FROM lim WHERE id = 6": "1.01",
		"SELECT price FROM lim WHERE id = 7": "-1.01",
		"SELECT price FROM lim WHERE id = 9": "12.5",
		"SELECT code FROM lim WHERE id = 1":  "abcde",
		"SELECT COUNT(*) FROM lim":           "9",
	} {
		var got interface{}
		if err := db.QueryRow(ctx, q).Scan(&got); err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		if fmt.Sprint(got) != want {
			t.Errorf("%s = %v, want %s", q, got, want)
		}
	}
}
