package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A bad regular expression is reported with the ICU error MySQL 8.4
// sends (it was "invalid regex pattern: error parsing regexp: ..."), an
// empty pattern and a '{' that starts no interval are refused as ICU
// refuses them (they matched), and positions and arguments are checked
// as in MySQL.
func TestRegexpICUErrors(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want string }{
		{"SELECT REGEXP_LIKE('a', '(')", "Mismatched parenthesis in regular expression."},
		{"SELECT 'a' REGEXP 'a)'", "Mismatched parenthesis in regular expression."},
		{"SELECT REGEXP_LIKE('a', '[a')", "The regular expression contains an unclosed bracket expression."},
		{"SELECT REGEXP_LIKE('a', 'a{2,1}')", "The maximum is less than the minumum in a {min,max} interval."}, //nolint:misspell // MySQL's spelling
		{"SELECT REGEXP_LIKE('a', 'a{x')", "Incorrect description of a {min,max} interval."},
		{"SELECT REGEXP_LIKE('a', 'a{,2}')", "Incorrect description of a {min,max} interval."},
		{"SELECT REGEXP_LIKE('a', '[z-a]')", "The regular expression contains an [x-y] character range where x comes after y."},
		{"SELECT REGEXP_LIKE('a', '\\\\1')", "Invalid back-reference in regular expression."},
		{"SELECT REGEXP_LIKE('a', '\\\\k')", "A capture group has an invalid name."},
		{"SELECT REGEXP_LIKE('a', 'a\\\\')", "Unrecognized escape sequence in regular expression."},
		{"SELECT REGEXP_LIKE('a', '*a')", "Syntax error in regular expression on line 1, character 1."},
		{"SELECT REGEXP_LIKE('a', 'a**')", "Syntax error in regular expression on line 1, character 3."},
		{"SELECT REGEXP_LIKE('a', '\\\\p{Foo}')", "Illegal argument to a regular expression."},
		{"SELECT REGEXP_LIKE('a', '')", "Illegal argument to a regular expression."},
		{"SELECT REGEXP_REPLACE('abc', '', '-')", "Illegal argument to a regular expression."},
		{"SELECT REGEXP_SUBSTR('abc', 'b', 0)", "Incorrect parameters in the call to native function 'regexp_substr'"},
		{"SELECT REGEXP_REPLACE('abc', 'b', 'X', 0)", "Incorrect parameters in the call to native function 'regexp_replace'"},
		{"SELECT REGEXP_INSTR('abc', 'b', 0)", "Index out of bounds in regular expression search."},
		{"SELECT REGEXP_REPLACE('abc', 'b', 'X', 5)", "Index out of bounds in regular expression search."},
		{"SELECT REGEXP_INSTR('abc', 'b', 1, 1, 2)", "Incorrect arguments to regexp_instr: return_option must be 1 or 0."},
		{"SELECT REGEXP_LIKE('a', 'b', 'z')", "Incorrect arguments to regexp_like"},
		{"SELECT REGEXP_REPLACE('a', 'a', 'b', 1, 0, 'z')", "Incorrect arguments to regexp_replace"},
	} {
		_, err := db.Query(ctx, c.q)
		if err == nil || err.Error() != c.want {
			t.Errorf("%s:\n got  %v\n want %s", c.q, err, c.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT REGEXP_LIKE('a', '[{]'), REGEXP_LIKE('a{', 'a\\\\{'), REGEXP_LIKE('aa', 'a{2}'), REGEXP_REPLACE('', 'a', '-')"); got != "false|true|true|" {
		t.Errorf("valid patterns: %s", got)
	}
}
