package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Regular expressions run on pkg/icuregex, which follows ICU as MySQL
// 8.4 runs it: back-references, look-around, possessive and atomic
// groups, \Q...\E, set operations, Unicode classes and full case
// folding, empty-match iteration in REGEXP_REPLACE, the match types and
// the time limit (3699). The results are MySQL 8.4's.
func TestRegexpICUEngineMatchesMySQL(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, c := range []struct{ q, want, err string }{
		{"SELECT REGEXP_SUBSTR('abcabc', '(abc)\\\\1')", "abcabc", ""},
		{"SELECT REGEXP_INSTR('price: 100 USD', '\\\\d+(?= USD)')", "8", ""},
		{"SELECT REGEXP_SUBSTR('foobar foobaz', '(?<=foo)ba[rz]', 1, 2)", "baz", ""},
		{"SELECT REGEXP_INSTR('aaa', 'a++a')", "0", ""},
		{"SELECT REGEXP_INSTR('aaab', '(?>a+)b')", "1", ""},
		{"SELECT REGEXP_REPLACE('John Smith', '(?<first>\\\\w+) (?<last>\\\\w+)', '${last}, ${first}')", "Smith, John", ""},
		{"SELECT REGEXP_REPLACE('abc', 'x*', '-')", "-a-b-c-", ""},
		{"SELECT REGEXP_REPLACE('a1b2c3', '[0-9]', '#', 3, 2)", "a1b2c#", ""},
		{"SELECT REGEXP_REPLACE('abcabc', '^a', 'X', 4)", "abcabc", ""},
		{"SELECT REGEXP_INSTR('abcabc', '^a', 4)", "4", ""},
		{"SELECT REGEXP_LIKE('STRASSE', 'straße', 'i')", "true", ""},
		{"SELECT REGEXP_LIKE('Straße', '^STRASSE$', 'i')", "true", ""},
		{"SELECT REGEXP_SUBSTR('çağrı İstanbul', '\\\\p{Lu}\\\\p{Ll}+')", "İstanbul", ""},
		{"SELECT REGEXP_REPLACE('a  b   c', '[[:space:]]+', ' ')", "a b c", ""},
		{"SELECT REGEXP_INSTR('x٣y', '\\\\d')", "2", ""},
		{"SELECT REGEXP_SUBSTR(CONCAT('one', CHAR(10 USING utf8mb4), 'two'), '^t\\\\w+', 1, 1, 'm')", "two", ""},
		{"SELECT REGEXP_SUBSTR(CONCAT('one', CHAR(10 USING utf8mb4), 'two'), 'e.t', 1, 1, 'n')", "e\nt", ""},
		{"SELECT REGEXP_LIKE(CONCAT('a', CHAR(13 USING utf8mb4)), 'a$', 'u')", "false", ""},
		{"SELECT REGEXP_LIKE('aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaac', '(a+)+b')", "", "Timeout exceeded in regular expression match."},
		{"SELECT REGEXP_LIKE(REPEAT('ab', 600000), '^(?:ab|cd)*$')", "", "Timeout exceeded in regular expression match."},
		{"SELECT REGEXP_LIKE('a', 'a\\\\Q*\\\\E')", "false", ""},
		{"SELECT REGEXP_LIKE('a*', 'a\\\\Q*\\\\E')", "true", ""},
		{"SELECT REGEXP_INSTR('xyz', '(?i)Y')", "2", ""},
		{"SELECT REGEXP_LIKE('a', '(?<=a+)b')", "", "The look-behind assertion exceeds the limit in regular expression."},
		{"SELECT REGEXP_LIKE('a', 'a{2000}')", "false", ""},
		{"SELECT REGEXP_LIKE('a', 'a{2,1}')", "", "The maximum is less than the minumum in a {min,max} interval."},
		{"SELECT REGEXP_LIKE('a', 'ab(c')", "", "Mismatched parenthesis in regular expression."},
		{"SELECT REGEXP_LIKE('a', 'a(?#comment)')", "true", ""},
		{"SELECT REGEXP_INSTR('a b', '(?x) b')", "3", ""},
		{"SELECT REGEXP_REPLACE('aaa', 'a*?', 'X')", "XaXaXaX", ""},
		{"SELECT REGEXP_REPLACE('hello', '(l)', '[$1$0]')", "he[ll][ll]o", ""},
		{"SELECT REGEXP_REPLACE('x', 'x', '\\\\$1')", "$1", ""},
		{"SELECT REGEXP_SUBSTR('ab12cd', '[[:alpha:]--[b]]+', 1, 2)", "cd", ""},
		{"SELECT REGEXP_INSTR('Hello', '\\\\bl')", "0", ""},
		{"SELECT REGEXP_INSTR('😀a😀b', 'b')", "4", ""},
		{"SELECT REGEXP_SUBSTR('😀a😀b', '.', 3)", "😀", ""},
		{"SELECT REGEXP_LIKE('Apple' COLLATE utf8mb4_0900_ai_ci, '^ap')", "true", ""},
		{"SELECT REGEXP_LIKE('Apple' COLLATE utf8mb4_0900_ai_ci, '^ap', 'c')", "false", ""},
		{"SELECT REGEXP_LIKE('a' COLLATE utf8mb4_0900_ai_ci, 'a**')", "", "Syntax error in regular expression on line 1, character 3."},
		{"SELECT REGEXP_INSTR('abc', '', 1)", "", "Illegal argument to a regular expression."},
	} {
		if c.err != "" {
			_, err := db.Query(ctx, c.q)
			if err == nil || err.Error() != c.err {
				t.Errorf("%s:\n got  %v\n want %s", c.q, err, c.err)
			}
			continue
		}
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got  %q\n want %q", c.q, got, c.want)
		}
	}
}
