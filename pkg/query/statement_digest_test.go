package query

import (
	"bufio"
	"os"
	"strings"
	"testing"
)

// TestStatementDigestMatchesMySQL compares digests and digest texts with
// MySQL 8.4's STATEMENT_DIGEST and STATEMENT_DIGEST_TEXT
// (testdata/statement_digests.tsv): values, lists and rows fold alike,
// keywords print their last spelling and the hash covers MySQL's token
// numbers, so DIGEST values are MySQL's.
func TestStatementDigestMatchesMySQL(t *testing.T) {
	f, err := os.Open("testdata/statement_digests.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	n := 0
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) != 3 {
			t.Fatalf("bad line %q", line)
		}
		n++
		hash, text := StatementDigest(parts[0], false, false)
		if hash != parts[1] || text != parts[2] {
			t.Errorf("%s\n  MySQL %s %s\n  got   %s %s", parts[0], parts[1], parts[2], hash, text)
		}
	}
	if n < 500 {
		t.Fatalf("only %d statements", n)
	}
}

// TestStatementDigestModes reads "x" as an identifier with ANSI_QUOTES
// and keeps backslashes with NO_BACKSLASH_ESCAPES.
func TestStatementDigestModes(t *testing.T) {
	if _, text := StatementDigest(`SELECT "a" FROM t`, true, false); text != "SELECT `a` FROM `t`" {
		t.Fatalf("ANSI_QUOTES: %s", text)
	}
	if _, text := StatementDigest(`SELECT "a" FROM t`, false, false); text != "SELECT ? FROM `t`" {
		t.Fatalf("default: %s", text)
	}
	// 'a\' ends at the backslash's quote without escapes: one string, then b.
	if _, text := StatementDigest(`SELECT 'a\', b`, false, true); text != "SELECT ? , `b`" {
		t.Fatalf("NO_BACKSLASH_ESCAPES: %s", text)
	}
}
