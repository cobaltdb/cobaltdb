package query

import (
	"strings"
	"testing"
)

// SELECT modifiers and table value constructors are refused as MySQL 8.4
// refuses them, and SQL_NO_CACHE modifiers are counted for warning 1681.
func TestSelectModifierErrors(t *testing.T) {
	for sql, want := range map[string]string{
		"SELECT DISTINCT ALL 1":              "Incorrect usage of ALL and DISTINCT",
		"SELECT ALL SQL_NO_CACHE DISTINCT 1": "Incorrect usage of ALL and DISTINCT",
		"SELECT ALL DISTINCTROW 1":           "Incorrect usage of ALL and DISTINCT",
		"VALUES ROW()":                       "Each row of a VALUES clause must have at least one column",
		"VALUES ROW(1), ROW(2), ROW(3, 4)":   "Column count doesn't match value count at row 3",
	} {
		if _, err := Parse(sql); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: got %v, want %q", sql, err, want)
		}
	}
	for sql, want := range map[string]int{
		"SELECT SQL_NO_CACHE 1":                         1,
		"SELECT SQL_NO_CACHE SQL_NO_CACHE 1":            2,
		"SELECT 1 UNION SELECT DISTINCT sql_no_cache 2": 1,
		"SELECT 1 AS SQL_NO_CACHE":                      0,
		"SELECT `SQL_NO_CACHE` 1":                       0,
		"SELECT 'SQL_NO_CACHE'":                         0,
	} {
		if got := NoCacheModifiers(sql); got != want {
			t.Errorf("NoCacheModifiers(%s) = %d, want %d", sql, got, want)
		}
	}
}
