package query

import (
	"strings"
	"testing"
)

// TestDashCommentNeedsSpace pins MySQL's "--" rule: a line comment only
// when the second dash is followed by whitespace, a control character or
// the end; otherwise two minus signs. "SELECT 5--2; SELECT 1" was one
// statement whose tail was a comment.
func TestDashCommentNeedsSpace(t *testing.T) {
	stmts := SplitStatements("SELECT 5--2; SELECT --1;\nSELECT 3 -- c; x\n;SELECT 4--")
	want := []string{"SELECT 5--2", "SELECT --1", "SELECT 3 -- c; x", "SELECT 4--"}
	if len(stmts) != len(want) {
		t.Fatalf("SplitStatements = %q, want %q", stmts, want)
	}
	for i := range want {
		if got := strings.TrimSuffix(strings.TrimSpace(stmts[i]), ";"); strings.TrimSpace(got) != want[i] {
			t.Errorf("statement %d = %q, want %q", i, stmts[i], want[i])
		}
	}
	for _, sql := range []string{"SELECT 5--2", "SELECT --1", "SELECT 3 -- c\n", "SELECT 4--"} {
		if _, err := Parse(sql); err != nil {
			t.Errorf("Parse(%q): %v", sql, err)
		}
	}
}
