package engine

import (
	"strings"
	"testing"
)

// Regular expression functions refuse a binary replacement next to a
// character string, and compile their pattern before reading a NULL
// subject, as MySQL 8.4 does.
func TestRegexpReplacementCharsetAndNullSubject(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for q, want := range map[string]string{
		"SELECT REGEXP_REPLACE('abc', 'b', 0x78)":    "cannot be used in conjunction with 'binary' in call to regexp_replace",
		"SELECT REGEXP_REPLACE(NULL, 'b', 0x61)":     "cannot be used in conjunction with 'binary' in call to regexp_replace",
		"SELECT REGEXP_REPLACE(0x616263, 0x62, 'x')": "Character set 'binary' cannot be used",
		"SELECT NULL REGEXP ''":                      "Illegal argument to a regular expression.",
		"SELECT REGEXP_SUBSTR(NULL, '[', 1)":         "unclosed bracket",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want an error containing %q", q, err, want)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT REGEXP_REPLACE(0x616263, 0x62, 3), NULL REGEXP 'a', REGEXP_INSTR(NULL, 'a', 5)"), "a3c,<nil>,<nil>"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
