package query

import "testing"

func TestEngineDialectText(t *testing.T) {
	mysql := ParseOptions{DoubleQuotedStrings: true, PipesAsOr: true}
	for _, c := range []struct {
		in   string
		opts ParseOptions
		want string
	}{
		{`SELECT "abc", 'x'`, mysql, `SELECT 'abc', 'x'`},
		{`SELECT "it's", "a\"b", "c""d", "e\\f"`, mysql, `SELECT 'it''s', 'a"b', 'c"d', 'e\\f'`},
		{`SELECT 1||0, a || b`, mysql, `SELECT 1 OR 0, a OR b`},
		{"SELECT `x`, \"y\" -- \"c\"\n", mysql, "SELECT `x`, 'y' -- \"c\"\n"},
		{`SELECT "abc"`, ParseOptions{}, `SELECT "abc"`},
		{`SELECT 'a\b', "c\d"`, ParseOptions{DoubleQuotedStrings: true, NoBackslashEscapes: true}, `SELECT 'a\\b', 'c\\d'`},
		{`SELECT 'plain'`, mysql, `SELECT 'plain'`},
		{`SELECT GROUP_CONCAT(h, '-'), GROUP_CONCAT(DISTINCT h, '-'), GROUP_CONCAT(h, f(a, b) ORDER BY h), group_concat(x, (y))`, ParseOptions{MySQLGroupConcat: true}, `SELECT GROUP_CONCAT(h, '-' SEPARATOR ','), GROUP_CONCAT(DISTINCT h, '-'), GROUP_CONCAT(h, f(a, b) ORDER BY h), group_concat(x, (y) SEPARATOR ',')`},
		{`SELECT GROUP_CONCAT(h SEPARATOR '-'), GROUP_CONCAT(a, b, c)`, ParseOptions{MySQLGroupConcat: true}, `SELECT GROUP_CONCAT(h SEPARATOR '-'), GROUP_CONCAT(a, b, c)`},
	} {
		if got := EngineDialectText(c.in, c.opts); got != c.want {
			t.Errorf("EngineDialectText(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}
