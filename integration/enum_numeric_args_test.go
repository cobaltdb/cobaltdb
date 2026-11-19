package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestEnumNumericFunctionArguments pins MySQL 8.4's reading of ENUM and SET
// columns passed to functions that take numbers: the ENUM's position and
// the SET's bit mask. They were read as the member's text, so ABS(e) and
// ROUND(e) were 0, LEFT(s, e) empty and ELT(e, ...) NULL, MOD(e, 2) failed,
// and e BETWEEN 2 AND 3 and INTERVAL e DAY ignored the position.
func TestEnumNumericFunctionArguments(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE en (id INT PRIMARY KEY, cat ENUM('a','b','c'), fl SET('x','y','z'))")
	mustExec(t, db, ctx, "INSERT INTO en VALUES (1, 'b', 'x,z'), (2, 'c', 'y'), (3, NULL, NULL)")
	checks := []struct{ sql, want string }{
		{"SELECT ELT(cat, 'one', 'two', 'three'), ABS(cat), ROUND(cat), MOD(cat, 2), POW(cat, 2) FROM en ORDER BY id",
			"two|2|2|0|4;three|3|3|1|9;NULL|NULL|NULL|NULL|NULL"},
		{"SELECT LPAD('x', cat, '-'), REPEAT('z', cat), LEFT('abcdef', cat), SUBSTR('abcdef', cat), FORMAT(cat, 1) FROM en ORDER BY id",
			"-x|zz|ab|bcdef|2.0;--x|zzz|abc|cdef|3.0;NULL|NULL|NULL|NULL|NULL"},
		{"SELECT DATE_ADD('2024-01-01', INTERVAL cat DAY), cat BETWEEN 2 AND 3, cat DIV 1, CEIL(cat) FROM en WHERE id < 3 ORDER BY id",
			"2024-01-03|true|2|2;2024-01-04|true|3|3"},
		// String functions keep the text: HEX of the member, GREATEST
		// compares strings.
		{"SELECT HEX(cat), GREATEST(cat, 1), BIN(cat) FROM en WHERE id = 1", "62|b|0"},
		{"SELECT ABS(fl), fl BETWEEN 1 AND 5, LEFT('abcdef', fl) FROM en WHERE id < 3 ORDER BY id", "5|true|abcde;2|true|ab"},
	}
	for _, c := range checks {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s\n got  %s\n want %s", c.sql, got, c.want)
		}
	}
}
