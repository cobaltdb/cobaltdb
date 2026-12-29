package query

import (
	"errors"
	"testing"
)

// TestSetTransactionGrammar pins MySQL's grammar of SET TRANSACTION's
// characteristics: one isolation level and one access mode at most,
// comma separated, a 1064 near the first token breaking it.
func TestSetTransactionGrammar(t *testing.T) {
	for _, tc := range []struct{ sql, near string }{
		{"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY", ""},
		{"SET GLOBAL TRANSACTION READ WRITE", ""},
		{"SET SESSION TRANSACTION ISOLATION LEVEL READ UNCOMMITTED", ""},
		{"SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, ISOLATION LEVEL READ COMMITTED", "ISOLATION LEVEL READ COMMITTED"},
		{"SET TRANSACTION READ WRITE, READ ONLY", "READ ONLY"},
		{"SET TRANSACTION READ ONLY ISOLATION LEVEL SERIALIZABLE", "ISOLATION LEVEL SERIALIZABLE"},
		{"SET TRANSACTION ISOLATION LEVEL BOGUS", "BOGUS"},
		{"SET TRANSACTION ISOLATION LEVEL READ", ""},
		{"SET TRANSACTION", ""},
	} {
		_, err := Parse(tc.sql)
		wantErr := tc.near != "" || tc.sql == "SET TRANSACTION ISOLATION LEVEL READ" || tc.sql == "SET TRANSACTION"
		if (err != nil) != wantErr {
			t.Errorf("%s: %v", tc.sql, err)
			continue
		}
		var se *SyntaxError
		if err != nil && (!errors.As(err, &se) || se.Near != tc.near) {
			t.Errorf("%s: %v, want near %q", tc.sql, err, tc.near)
		}
	}
}
