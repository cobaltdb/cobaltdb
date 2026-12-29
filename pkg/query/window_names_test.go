package query

import "testing"

// Named window errors are MySQL 8.4's (messages and choices from a MySQL
// server); windows that resolve still parse.
func TestNamedWindowErrors(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT a FROM t WINDOW w AS (), W AS ()":                                    "Window 'w' is defined twice.",
		"SELECT ROW_NUMBER() OVER nope FROM t":                                       "Window name 'nope' is not defined.",
		"SELECT ROW_NUMBER() OVER (nope ORDER BY a) FROM t":                          "Window name 'nope' is not defined.",
		"SELECT a FROM t WINDOW w AS (), w AS (), v AS (nope)":                       "Window name 'nope' is not defined.",
		"SELECT a FROM t WINDOW v AS (w), w AS (v)":                                  "There is a circularity in the window dependency graph.",
		"SELECT a FROM t WINDOW v AS (), w AS (v PARTITION BY a)":                    "A window which depends on another cannot define partitioning.",
		"SELECT ROW_NUMBER() OVER (v) FROM t WINDOW v AS (ROWS UNBOUNDED PRECEDING)": "Window 'v' has a frame definition, so cannot be referenced by another window.",
		"SELECT a FROM t WINDOW v AS (ORDER BY a), w AS (v ORDER BY b)":              "Window 'w' cannot inherit 'v' since both contain an ORDER BY clause.",
		"SELECT ROW_NUMBER() OVER (v ORDER BY b) FROM t WINDOW v AS (ORDER BY a)":    "Window '<unnamed window>' cannot inherit 'v' since both contain an ORDER BY clause.",
	} {
		if _, err := Parse(sql); err == nil || err.Error() != want {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	for _, sql := range []string{
		"SELECT ROW_NUMBER() OVER v FROM t WINDOW v AS (ROWS UNBOUNDED PRECEDING)",
		"SELECT a FROM t WINDOW w AS () UNION SELECT a FROM t WINDOW w AS ()",
		"SELECT SUM(a) OVER w2 FROM t WINDOW w AS (PARTITION BY b), w2 AS (w ORDER BY a)",
		"SELECT SUM(a) OVER (w ROWS UNBOUNDED PRECEDING) FROM t WINDOW Ww AS (ORDER BY a), w AS (ww)",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}
