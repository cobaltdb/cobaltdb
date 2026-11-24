package query

import (
	"sort"
	"testing"
)

// The keyword forms of SUBSTRING and TRIM are tried first and backtracked
// from; the placeholders parsed ahead must not shift the later ones
// (SELECT ?, SUBSTRING(?, ?, ?) failed with "placeholder index out of
// range").
func TestPlaceholderIndexesSurviveBacktracking(t *testing.T) {
	for _, sql := range []string{
		"SELECT ?, SUBSTRING(?, ?, ?)",
		"SELECT ?, SUBSTR(?, ?, ?)",
		"SELECT ?, MID(?, ?, ?)",
		"SELECT ?, TRIM(?), ?, ?",
		"SELECT ?, SUBSTRING(? FROM ? FOR ?)",
		"SELECT ?, TRIM(? FROM ?), ?",
	} {
		stmt, err := Parse(sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		var got []int
		for _, col := range stmt.(*SelectStmt).Columns {
			collectTestPlaceholders(col, &got)
		}
		sort.Ints(got) // MYSQL_TRIM(str, remstr, mode) lists str first
		for i, idx := range got {
			if idx != i {
				t.Fatalf("%s: placeholder indexes %v", sql, got)
			}
		}
		if len(got) != 4 {
			t.Fatalf("%s: %d placeholders, want 4", sql, len(got))
		}
	}
}

func collectTestPlaceholders(e Expression, out *[]int) {
	switch x := e.(type) {
	case *PlaceholderExpr:
		*out = append(*out, x.Index)
	case *AliasExpr:
		collectTestPlaceholders(x.Expr, out)
	case *FunctionCall:
		for _, a := range x.Args {
			collectTestPlaceholders(a, out)
		}
	}
}
