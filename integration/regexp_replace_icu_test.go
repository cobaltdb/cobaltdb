package integration

import (
	"strings"
	"testing"
)

// REGEXP_REPLACE reads its replacement in ICU's syntax, as MySQL 8.4
// does: a backslash makes the next character literal, $n names the
// longest existing group number and ${name} a named group; another $ is
// 3887 and a missing group 3686. Go's template rules applied before
// ('a\\b' kept the backslash, '$1z' named a group "1z").
func TestRegexpReplaceICUReplacement(t *testing.T) {
	db, ctx := p2db(t)
	for _, c := range []struct{ sql, want string }{
		{`SELECT REGEXP_REPLACE('x', 'x', 'a\\b'), REGEXP_REPLACE('x', 'x', 'a\\$1'), REGEXP_REPLACE('x', 'x', 'a\\\\b')`, `ab|a$1|a\b`},
		{`SELECT REGEXP_REPLACE('xy', '(x)', '$1z'), REGEXP_REPLACE('xy', '(x)', '$10'), REGEXP_REPLACE('xy', '(?<g>x)', '${g}!')`, "xzy|x0y|x!y"},
		{`SELECT REGEXP_REPLACE('xy', 'x', 'a\\'), REGEXP_REPLACE('zz', '(x)', '$2'), REGEXP_REPLACE('abcb', 'b', '<$0>', 1, 2)`, "ay|zz|abc<b>"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %q, want %q", c.sql, got, c.want)
		}
	}
	for sql, want := range map[string]string{
		`SELECT REGEXP_REPLACE('xy', '(x)', 'a$b')`: "A capture group has an invalid name.",
		`SELECT REGEXP_REPLACE('xy', '(x)', '$2')`:  "Index out of bounds in regular expression search.",
	} {
		if got := rowsToStr(t, db, ctx, sql); !strings.Contains(got, want) {
			t.Errorf("%s = %q, want %q", sql, got, want)
		}
	}
}
