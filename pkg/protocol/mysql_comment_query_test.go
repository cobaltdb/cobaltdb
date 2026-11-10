package protocol

import (
	"errors"
	"testing"
)

// A COM_QUERY of comments only is answered with OK, as MySQL does; a '#'
// comment failed to tokenize, so Kimai's "#prevent empty warning"
// migration statement got a syntax error.
func TestCommentOnlyQueryHashComments(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want int
	}{
		{"#prevent empty warning - no SQL to execute", queryOnlyComments},
		{"# a\n-- b\n/* c */", queryOnlyComments},
		{"-- only comment", queryOnlyComments},
		{"# c\nSELECT 1", queryHasStatement},
		{"  ;", queryEmpty},
	} {
		if got := commentOnlyQuery(tc.sql); got != tc.want {
			t.Errorf("%q: got %d, want %d", tc.sql, got, tc.want)
		}
	}
}

// An AUTO_INCREMENT column left without a key is MySQL's 1075.
func TestMySQLErrorCodeWrongAutoKey(t *testing.T) {
	err := errors.New("incorrect table definition; there can be only one auto column and it must be defined as a key")
	if code := mysqlErrorCode(err); code != 1075 {
		t.Fatalf("code %d, want 1075", code)
	}
	if state := mysqlSQLState(1075); state != "42000" {
		t.Fatalf("SQLSTATE %s, want 42000", state)
	}
}
