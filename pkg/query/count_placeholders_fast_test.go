package query

import (
	"math/rand"
	"strings"
	"testing"
)

// TestCountPlaceholdersFastMatchesLexer compares the quote- and
// comment-aware scan with the lexer's count on fixed and random texts:
// whenever the scan answers, it must give the lexer's number.
func TestCountPlaceholdersFastMatchesLexer(t *testing.T) {
	texts := []string{
		"SELECT * FROM t WHERE a = ? AND b = ?",
		"SELECT '?' , ? FROM t",
		`SELECT "a?b", 'it''s ?', 'esc \' ?', ?`,
		"SELECT `we?rd`, ? FROM `t``?`",
		"SELECT ? # comment ?\n, ?",
		"SELECT ? /* ? */ , ?",
		"SELECT ? -- comment ?\n, ?",
		"SELECT 1--?",
		"SELECT /*!50000 ? */ 1",
		"INSERT INTO t VALUES (?, ?, '?'), (?, ?, \"?\")",
		"SELECT 'unterminated ?",
	}
	pieces := []string{"?", "'", "\"", "`", "\\", "#", "\n", "--", " ", "/*", "*/", "a", "''", "/*!", "1", "-"}
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		var b strings.Builder
		b.WriteString("SELECT ")
		for j := r.Intn(12); j >= 0; j-- {
			b.WriteString(pieces[r.Intn(len(pieces))])
		}
		texts = append(texts, b.String())
	}
	answered := 0
	for _, s := range texts {
		n, ok := countPlaceholdersFast(s)
		if !ok {
			continue
		}
		tokens, err := Tokenize(s)
		if err != nil {
			continue // the lexer refuses it: any count is moot
		}
		answered++
		want := 0
		for _, tok := range tokens {
			if tok.Type == TokenQuestion {
				want++
			}
		}
		if n != want {
			t.Errorf("%q: fast count %d, lexer %d", s, n, want)
		}
	}
	if answered < 1000 {
		t.Fatalf("the fast scan answered only %d texts", answered)
	}
}
