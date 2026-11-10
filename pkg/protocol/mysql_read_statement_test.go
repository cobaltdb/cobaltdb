package protocol

import "testing"

// A prepared statement that fails reports its own error when it is a
// read; a parenthesized set operation ((SELECT ...) UNION (SELECT ...),
// Laravel's union builder) was not recognized as one and its error became
// "unsupported statement type: *query.UnionStmt".
func TestIsReadStatementParenthesized(t *testing.T) {
	for sql, want := range map[string]bool{
		"(select 1) union (select 2)":          true,
		" ( (SELECT a FROM t))":                true,
		"TABLE t":                              true,
		"VALUES ROW(1)":                        true,
		"WITH c AS (SELECT 1) SELECT * FROM c": true,
		"INSERT INTO t VALUES (1)":             false,
		"(UPDATE t SET a = 1)":                 false,
	} {
		if got := isReadStatement(sql); got != want {
			t.Errorf("isReadStatement(%q) = %v, want %v", sql, got, want)
		}
	}
}
