package integration

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestExactDecimalValues pins DECIMAL values with more significant digits
// than float64 holds (DECIMAL(36,18) amounts, DECIMAL(30,10)) and BIGINT
// UNSIGNED values past 2^63. DECIMAL was stored as float64, so
// 12345678901234567890.0123456789 came back as 12345678901234567168 and
// 1.123456789012345678 as 1.1234567890123457; BIGINT UNSIGNED refused
// 18446744073709551615 (1264). Values, arithmetic, aggregates, ordering,
// index lookups and rounding are exact now and survive a reopen, as in
// MySQL 8.4; REAL columns keep their float values.
func TestExactDecimalValues(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dec.db")
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE c (id INT PRIMARY KEY, amt DECIMAL(36,18), r DOUBLE, KEY ka (amt))",
		"INSERT INTO c VALUES (1, 1.123456789012345678, 0.30000000000000004), (2, 123456789.123456789012345678, 1), " +
			"(3, 0.000000000000000001, 2), (4, 2.5, 3), (5, '99999999999999999.999999999999999999', 4)",
		"CREATE TABLE m (id INT PRIMARY KEY, big DECIMAL(30,10), u BIGINT UNSIGNED, KEY ku (u))",
		"INSERT INTO m VALUES (1, 12345678901234567890.0123456789, 18446744073709551615), (2, 0.1, 9223372036854775808), (3, 5, 5)",
		// A row with text needing JSON escapes is encoded by encoding/json.
		"CREATE TABLE q (id INT PRIMARY KEY, amt DECIMAL(36,18), s TEXT)",
		`INSERT INTO q VALUES (1, 1.123456789012345678, 'q"uote\\x')`,
	} {
		mustExec(t, db, ctx, q)
	}
	check := func(db *engine.DB) {
		t.Helper()
		cases := []struct{ q, want string }{
			{"SELECT id, CAST(amt AS CHAR) FROM c ORDER BY amt", "3|0.000000000000000001;1|1.123456789012345678;4|2.500000000000000000;2|123456789.123456789012345678;5|99999999999999999.999999999999999999"},
			{"SELECT id FROM c WHERE amt = 1.123456789012345678", "1"},
			{"SELECT id FROM c WHERE amt = '123456789.123456789012345678'", "2"},
			{"SELECT id FROM c WHERE amt BETWEEN 1 AND 3 ORDER BY id", "1;4"},
			{"SELECT SUM(amt), MAX(amt) FROM c", "100000000123456792.746913578024691356|99999999999999999.999999999999999999"},
			{"SELECT amt * 2, amt - 1, -amt, ABS(-amt) FROM c WHERE id = 1", "2.246913578024691356|0.123456789012345678|-1.123456789012345678|1.123456789012345678"},
			{"SELECT CAST(ROUND(amt, 2) AS CHAR), CAST(TRUNCATE(amt, 3) AS CHAR), FLOOR(amt), CEIL(amt) FROM c WHERE id = 2", "123456789.12|123456789.123|123456789|123456790"},
			// The quotient holds do_div_mod's 27 digits and is shown at
			// its scale of 22, as MySQL does.
			{"SELECT amt / 3, CAST(amt / 3 AS CHAR) FROM c WHERE id = 1", "0.374485596337448559333333333|0.3744855963374485593333"},
			{"SELECT CAST(amt AS CHAR) FROM c WHERE id = 1", "1.123456789012345678"},
			{"SELECT r FROM c WHERE id = 1", "0.30000000000000004"},
			{"SELECT big, big + 1 FROM m WHERE id = 1", "12345678901234567890.0123456789|12345678901234567891.0123456789"},
			{"SELECT id, u FROM m ORDER BY u", "3|5;2|9223372036854775808;1|18446744073709551615"},
			{"SELECT id FROM m WHERE u = 18446744073709551615", "1"},
			{"SELECT SUM(u), u - 1 FROM m WHERE id = 1", "18446744073709551615|18446744073709551614"},
			{"SELECT CAST(amt AS CHAR), amt = 1.123456789012345678 FROM q", "1.123456789012345678|true"},
			{"SELECT JSON_ARRAY(amt) FROM q", "[1.123456789012345678]"},
		}
		for _, c := range cases {
			if got := rowsToStr(t, db, ctx, c.q); got != c.want {
				t.Errorf("%s = %s, want %s", c.q, got, c.want)
			}
		}
	}
	check(db)
	mustExec(t, db, ctx, "UPDATE c SET amt = amt + 0.000000000000000001 WHERE id = 1")
	if got := rowsToStr(t, db, ctx, "SELECT amt FROM c WHERE id = 1"); got != "1.123456789012345679" {
		t.Errorf("after UPDATE amt = %s", got)
	}
	mustExec(t, db, ctx, "UPDATE c SET amt = amt - 0.000000000000000001 WHERE id = 1")
	for _, q := range []string{
		"INSERT INTO c VALUES (6, 1000000000000000000, 0)",     // 19 integer digits > 18
		"INSERT INTO m VALUES (4, 0, 18446744073709551616)",    // past 2^64-1
		"INSERT INTO m VALUES (5, 0, -1)",                      // UNSIGNED
		"INSERT INTO m VALUES (6, 100000000000000000000.5, 0)", // 21 integer digits > 20
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(strings.ToLower(err.Error()), "range") {
			t.Errorf("%s: err = %v, want out of range", q, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	check(db)
}
