package query

import "testing"

// BINARY before a keyword-named function or CASE parses as MySQL's
// BINARY operator: BINARY RIGHT(s, 1) was a syntax error.
func TestBinaryOperatorBeforeKeywordFunction(t *testing.T) {
	for _, q := range []string{
		"SELECT BINARY RIGHT('ab', 1)",
		"SELECT BINARY LEFT('ab', 1)",
		"SELECT BINARY IF(1, 'a', 'b')",
		"SELECT BINARY REPLACE('a', 'a', 'b')",
		"SELECT BINARY INSERT('ab', 1, 1, 'x')",
		"SELECT BINARY TRIM(' a')",
		"SELECT BINARY CASE WHEN 1 THEN 'a' END",
		"SELECT CAST('a' AS BINARY), CONVERT('a', BINARY)",
	} {
		if _, err := Parse(q); err != nil {
			t.Errorf("%s: %v", q, err)
		}
	}
}
