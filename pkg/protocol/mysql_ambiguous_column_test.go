package protocol

import (
	"errors"
	"testing"
)

// TestAmbiguousColumnMessageNamesClause pins MySQL's 1052 wording: the
// message names the clause the ambiguous name is in (it always said
// "field list").
func TestAmbiguousColumnMessageNamesClause(t *testing.T) {
	for msg, want := range map[string]string{
		"ambiguous column name: b in where clause":     "Column 'b' in where clause is ambiguous",
		"ambiguous column name: b in order clause":     "Column 'b' in order clause is ambiguous",
		"ambiguous column name: id in group statement": "Column 'id' in group statement is ambiguous",
		"ambiguous column name: b":                     "Column 'b' in field list is ambiguous",
		// MySQL's wording behind a statement's prefix (#46).
		"failed to execute UPDATE join: Column 'id' in from clause is ambiguous": "Column 'id' in from clause is ambiguous",
		"Column 'id' in from clause is ambiguous":                                "Column 'id' in from clause is ambiguous",
	} {
		code, got := mysqlErrorText(errors.New(msg), "d")
		if code != 1052 || got != want {
			t.Errorf("%q -> %d %q, want 1052 %q", msg, code, got, want)
		}
	}
}
