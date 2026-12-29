package query

import (
	"errors"
	"testing"
)

// Every row of a table value constructor is ROW(...): MySQL refuses a bare
// (...) list in one, mixed with ROW(...) rows or not (1064).
func TestValuesRowsNeedROW(t *testing.T) {
	for q, ok := range map[string]bool{
		"VALUES ROW(1, 2), ROW(3, 4)":                    true,
		"INSERT INTO t VALUES ROW(9, 'w'), ROW(10, 'v')": true,
		"INSERT INTO t VALUES (9, 'w'), (10, 'v')":       true,
		"INSERT INTO t VALUES ROW(9, 'w'), (10, 'v')":    false,
		"SELECT * FROM (VALUES ROW(1), (2)) AS d":        false,
		"SELECT * FROM (VALUES (1)) AS d":                false,
		"SELECT 1 UNION VALUES ROW(2)":                   true,
		"SELECT 1 WHERE 1 < ALL (VALUES ROW(2), ROW(3))": true,
	} {
		_, err := Parse(q)
		if (err == nil) != ok {
			t.Errorf("%s: %v", q, err)
		}
		if err != nil && !ok {
			var se *SyntaxError
			if !errors.As(err, &se) {
				t.Errorf("%s: %T %v, want a syntax error", q, err, err)
			}
		}
	}
}
