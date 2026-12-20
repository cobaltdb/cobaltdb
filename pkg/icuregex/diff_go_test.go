package icuregex

import (
	"math/rand"
	"regexp"
	"strings"
	"testing"
)

// randPattern builds a pattern both ICU and Go read the same way.
func randPattern(r *rand.Rand, depth int) string {
	atoms := []string{"a", "b", "c", "[ab]", "[^a]", ".", `\d`, `\w`, `\s`, " ", "1", `\.`, "x"}
	if depth > 2 {
		return atoms[r.Intn(len(atoms))]
	}
	switch r.Intn(9) {
	case 0:
		return "(" + randPattern(r, depth+1) + ")"
	case 1:
		return "(?:" + randPattern(r, depth+1) + "|" + randPattern(r, depth+1) + ")"
	case 2, 3:
		return randPattern(r, depth+1) + randPattern(r, depth+1)
	case 4:
		q := []string{"*", "+", "?", "{2}", "{1,3}", "{0,2}", "{2,}", "*?", "+?", "??", "{1,2}?"}
		return "(" + randPattern(r, depth+1) + ")" + q[r.Intn(len(q))]
	case 5:
		q := []string{"*", "+", "?", "{2,3}", "*?"}
		return atoms[r.Intn(len(atoms))] + q[r.Intn(len(q))]
	case 6:
		return []string{"^", "$", `\b`, `\B`}[r.Intn(4)] + randPattern(r, depth+1)
	case 7:
		return randPattern(r, depth+1) + []string{"$", `\b`, `\z`}[r.Intn(3)]
	}
	return atoms[r.Intn(len(atoms))]
}

func randSubject(r *rand.Rand) string {
	alpha := "abcx1 ."
	var b strings.Builder
	for n := r.Intn(9); n > 0; n-- {
		b.WriteByte(alpha[r.Intn(len(alpha))])
	}
	return b.String()
}

// TestDifferentialAgainstGo compares the first match and its groups with
// Go's regexp, whose leftmost-first matching is a backtracker's, on
// patterns and ASCII subjects (no line terminators) the two read alike.
func TestDifferentialAgainstGo(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	n, diffs := 0, 0
	for n < 20000 {
		p := randPattern(r, 0)
		gore, err := regexp.Compile(p)
		if err != nil {
			continue
		}
		re, err := Compile(p, Options{})
		if err != nil {
			t.Fatalf("Compile(%q): %v", p, err)
		}
		ast, _, _ := parse(p, flags{})
		emptyLoop := hasEmptyLoop(ast)
		for k := 0; k < 5; k++ {
			s := randSubject(r)
			n++
			want := gore.FindStringSubmatchIndex(s)
			got, err := re.FindAll(s, 0, false, 1, Limits{})
			if err != nil {
				t.Fatalf("FindAll(%q, %q): %v", p, s, err)
			}
			var first []int
			if len(got) > 0 {
				first = got[0]
			}
			if emptyLoop && len(want) > 2 && len(first) > 2 {
				// A loop whose body matched empty keeps that iteration's
				// groups in ICU (MySQL 8.4 agrees), not in Go.
				want, first = want[:2], first[:2]
			}
			if !sameInts(want, first) {
				diffs++
				if diffs <= 20 {
					t.Errorf("%q on %q: got %v, Go %v", p, s, first, want)
				}
			}
		}
	}
	if diffs > 0 {
		t.Errorf("%d of %d differ", diffs, n)
	}
}

func sameInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// hasEmptyLoop reports a repetition whose body can match empty text.
func hasEmptyLoop(n *node) bool {
	if n.kind == nRepeat && (n.max < 0 || n.max > 1) {
		if lo, _ := lengths(n.sub[0]); lo == 0 {
			return true
		}
	}
	for _, s := range n.sub {
		if hasEmptyLoop(s) {
			return true
		}
	}
	return false
}
