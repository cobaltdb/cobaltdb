package query

import (
	"strings"
	"testing"
)

// Rows compared with values of another width are MySQL's 1241, worded by
// the left operand's width; rows nested in rows compare as rows.
func TestRowOperandColumns(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT (1, 2) = (1, 2, 3)":            "Operand should contain 2 column(s)",
		"SELECT (1, 2) IN ((1, 2), (1, 2, 3))": "Operand should contain 2 column(s)",
		"SELECT (1, 2) < (3)":                  "Operand should contain 2 column(s)",
		"SELECT 1 = (1, 2)":                    "Operand should contain 1 column(s)",
		"SELECT (1, (2, 3)) = (1, 2)":          "Operand should contain 2 column(s)",
		"SELECT (1, 2) IN (1, 2)":              "Operand should contain 2 column(s)",
	} {
		if _, err := Parse(sql); err == nil || !strings.HasSuffix(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	for _, sql := range []string{
		"SELECT (1, (2, 3)) = (1, (2, 3))",
		"SELECT (1, (2, 3)) < (1, (2, 4))",
		"SELECT ROW(1, 2) <=> (1, NULL)",
	} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
}
