package engine

import "testing"

// MySQL folds an LPAD/RPAD of a constant NULL or negative length, and a
// REPEAT of such a count, when it resolves the call, so a regular
// expression function over it meets no binary operand: NULL (or 0 for
// REPEAT's empty string), not 3995. Other binary operands still fail
// (MySQL 8.4's answers).
func TestRegexpOverFoldedPadIsNoBinaryOperand(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT REGEXP_INSTR(RPAD(0x616263, -1, 'çğü'), '^.')": "<nil>",
		"SELECT REGEXP_INSTR(LPAD(0x61, -1, 'x'), 'a')":        "<nil>",
		"SELECT REGEXP_INSTR(RPAD(0x61, NULL, 'x'), 'a')":      "<nil>",
		"SELECT REGEXP_INSTR(RPAD(0x61, -1 + 0, 'x'), 'a')":    "<nil>",
		"SELECT REGEXP_INSTR(RPAD(0x61, '-1', 'x'), 'a')":      "<nil>",
		"SELECT REGEXP_INSTR(REPEAT(0x61, -1), 'a')":           "0",
		"SELECT REGEXP_INSTR(REPEAT(0x61, NULL), 'a')":         "<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	queryFails(t, db, ctx, map[string]string{
		"SELECT REGEXP_INSTR(RPAD(0x61, 0, 'x'), 'a')": "Character set 'binary' cannot be used",
		"SELECT REGEXP_INSTR(REPEAT(0x61, 0), 'a')":    "Character set 'binary' cannot be used",
	})
}
