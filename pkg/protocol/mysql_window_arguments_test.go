package protocol

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// NTILE's bucket count and LAG/LEAD's offset are MySQL's "stable integer"
// (an unsigned integer literal, a placeholder or a variable; anything
// else is 1064 at the offending token), and a bucket count of 0, an
// offset past BIGINT or an NTH_VALUE row number that is no constant
// positive integer is 1210. They evaluated to NULL.
func TestWindowFunctionArguments(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT NTILE(0) OVER (ORDER BY id) FROM t":                    "1210 Incorrect arguments to ntile",
		"SELECT NTILE(00) OVER (ORDER BY id) FROM t":                   "1210 Incorrect arguments to ntile",
		"SELECT NTILE(9223372036854775808) OVER (ORDER BY id) FROM t":  "1210 Incorrect arguments to ntile",
		"SELECT LAG(v, 9223372036854775808) OVER (ORDER BY id) FROM t": "1210 Incorrect arguments to lag",
		"SELECT NTH_VALUE(v, 0) OVER (ORDER BY id) FROM t":             "1210 Incorrect arguments to nth_value",
		"SELECT NTH_VALUE(v, 1.5) OVER (ORDER BY id) FROM t":           "1210 Incorrect arguments to nth_value",
		"SELECT NTH_VALUE(v, NULL) OVER (ORDER BY id) FROM t":          "1210 Incorrect arguments to nth_value",
		"SELECT NTH_VALUE(v, v) OVER (ORDER BY id) FROM t":             "1210 Incorrect arguments to nth_value",
		"SELECT NTH_VALUE(v, '2') OVER (ORDER BY id) FROM t":           "1210 Incorrect arguments to nth_value",
		"SELECT NTILE(-1) OVER (ORDER BY id) FROM t":                   "1064 near '-1) OVER (ORDER BY id) FROM t'",
		"SELECT NTILE(1.5) OVER (ORDER BY id) FROM t":                  "1064 near '1.5) OVER (ORDER BY id) FROM t'",
		"SELECT NTILE(18446744073709551616) OVER (ORDER BY id) FROM t": "1064 near '18446744073709551616) OVER (ORDER BY id) FROM t'",
		"SELECT LAG(v, 1+1) OVER (ORDER BY id) FROM t":                 "1064 near '+1) OVER (ORDER BY id) FROM t'",
		"SELECT LAG(v, NULL) OVER (ORDER BY id) FROM t":                "1064 near 'NULL) OVER (ORDER BY id) FROM t'",
		"SELECT LEAD(v, 0x1) OVER (ORDER BY id) FROM t":                "1064 near '0x1) OVER (ORDER BY id) FROM t'",
	} {
		_, err := query.Parse(sql)
		if err == nil {
			t.Errorf("%s parsed", sql)
			continue
		}
		code, msg := mysqlErrorText(err, "db")
		wantCode, wantText, _ := strings.Cut(want, " ")
		if !strings.Contains(msg, wantText) || wantCode != strconv.Itoa(int(code)) {
			t.Errorf("%s: %d %q, want %s", sql, code, msg, want)
		}
	}
	for _, sql := range []string{
		"SELECT NTILE(2) OVER (ORDER BY id) FROM t",
		"SELECT NTILE(?) OVER (ORDER BY id) FROM t",
		"SELECT LAG(v, 0) OVER (ORDER BY id), LEAD(v, 1, -1) OVER (ORDER BY id) FROM t",
		"SELECT LAG(v, ?) OVER (ORDER BY id) FROM t",
		"SELECT NTH_VALUE(v, 2) OVER (ORDER BY id) FROM t",
	} {
		if _, err := query.Parse(sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}

// An ESCAPE of more than one character is MySQL's 1210.
func TestLikeEscapeOfTwoCharacters(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	_, err = db.Query(ctx, "SELECT 'ab' LIKE 'a' ESCAPE 'xy'")
	if err == nil {
		t.Fatal("ESCAPE 'xy' was accepted")
	}
	if code, msg := mysqlErrorText(err, "db"); code != 1210 || msg != "Incorrect arguments to ESCAPE" {
		t.Errorf("got %d %q, want 1210 Incorrect arguments to ESCAPE", code, msg)
	}
	rows, err := db.Query(ctx, "SELECT 'a%' LIKE 'a|%' ESCAPE '|', 'a' LIKE 'a' ESCAPE ''")
	if err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
}
