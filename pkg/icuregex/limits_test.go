package icuregex

import (
	"strings"
	"testing"
)

// TestLimitsMatchMySQL checks where searches run out of time (3699) or
// stack (3698) under MySQL 8.4's default @@regexp_time_limit (32) and
// @@regexp_stack_limit (8000000), against MySQL's results.
func TestLimitsMatchMySQL(t *testing.T) {
	lim := Limits{TimeLimit: 32, StackLimit: 8000000}
	cases := []struct {
		s, p string
		all  bool
		want string
	}{
		{strings.Repeat("a", 400000), "[ab]x", false, "E3699"},
		{strings.Repeat("a", 300000), "[ab]x", false, "0"},
		{strings.Repeat("a", 400000), "ax", false, "E3699"},
		{strings.Repeat("a", 400000), `\wx`, false, "E3699"},
		{strings.Repeat("a", 400000), "(?:a|b)x", false, "E3699"},
		{strings.Repeat("a", 300000), "(?:a|b)x", false, "E3699"},
		{strings.Repeat("a", 400000), "a", true, "E3699"},
		{strings.Repeat("a", 300000), "a", true, "300000"},
		{strings.Repeat("a", 300000), "[ab]", true, "300000"},
		{strings.Repeat("a", 300000), "(?:a|b)", true, "E3699"},
		{strings.Repeat("ab", 100000), "(?:a|b)", true, "E3699"},
		{strings.Repeat("ab", 80000), "(?:a|b)", true, "E3699"},
		{strings.Repeat("a", 400000), "^[ab]*$", false, "1"},
		{strings.Repeat("a", 400000), "^[ab]+$", false, "1"},
		{strings.Repeat("a", 300000), "^[ab]+$", false, "1"},
		{strings.Repeat("a", 400000), `^\w*$`, false, "E3699"},
		{strings.Repeat("a", 300000), `^\w*$`, false, "1"},
		{strings.Repeat("a", 400000), `^\p{L}*$`, false, "1"},
		{strings.Repeat("a", 400000), "^a*$", false, "E3699"},
		{strings.Repeat("a", 300000), "^a*$", false, "1"},
		{strings.Repeat("a", 300000), "^a{1,300000}$", false, "1"},
		{strings.Repeat("a", 300000), "^(?:a|b)*$", false, "E3699"},
		{strings.Repeat("a", 150000), "^(?:a|b)*$", false, "1"},
		{strings.Repeat("a", 300000), "^(?i)a*$", false, "1"},
		{strings.Repeat("a", 300000), "^a*?$", false, "1"},
		{strings.Repeat("a", 400000), "^a*?$", false, "E3699"},
		{strings.Repeat("a", 400000), "^.*?$", false, "E3699"},
		{strings.Repeat("ab", 20000), "^(?:ab)*$", false, "1"},
		{strings.Repeat("ab", 300000), "^(?:ab)*$", false, "1"},
		{strings.Repeat("ab", 100000), "^(ab)*$", false, "1"},
		{strings.Repeat("a", 1000000), "^.*$", false, "1"},
		{strings.Repeat("ab", 200000), "b", true, "200000"},
		{strings.Repeat("ab", 50000), "^(a|b)*$", false, "1"},
		{strings.Repeat("ab", 60000), "^(a|b)*$", false, "1"},
		{strings.Repeat("ab", 100000), "^(a|b)*$", false, "E3699"},
		{strings.Repeat("ab", 100000), "^(?:(a)|b)*$", false, "E3699"},
		{strings.Repeat("ab", 30000), "^(?:(a)|(b))*$", false, "1"},
		{strings.Repeat("ab", 60000), "^(?:(a)|(b))*$", false, "1"},
		{strings.Repeat("ab", 100000), "^(?:(a)|(b))*$", false, "E3699"},
		{strings.Repeat("abc", 40000), "^(?:(a)(b)(c)|x)*$", false, "1"},
		{strings.Repeat("abc", 80000), "^(?:(a)(b)(c)|x)*$", false, "1"},
		{strings.Repeat("a", 200000), "^(a)*$", false, "1"},
		{strings.Repeat("a", 300000), "^(a)*$", false, "1"},
		{strings.Repeat("a", 200000), "^(?:a)*?$", false, "1"},
		{strings.Repeat("a", 100000), "^(?:a|b){1,200000}$", false, "1"},
		{strings.Repeat("a", 100000), "^(a){1,200000}$", false, "1"},
		{strings.Repeat("a", 140000), "^(?:a|b)*$", false, "1"},
		{strings.Repeat("a", 140000), "^(?:a|b)+$", false, "1"},
		{strings.Repeat("a", 100000), "(?=a*b)", false, "E3699"},
	}
	for _, c := range cases {
		re, err := Compile(c.p, Options{})
		if err != nil {
			t.Fatal(err)
		}
		n := 1
		if c.all {
			n = -1
		}
		ms, err := re.FindAll(c.s, 0, false, n, lim)
		got := "0"
		if err != nil {
			got = "E" + itoa(int(err.(*Error).Code))
		} else if len(ms) > 0 {
			got = itoa(len(ms))
		}
		if got != c.want {
			t.Errorf("%q over %d code points: got %s, MySQL %s", c.p, len(c.s), got, c.want)
		}
	}
}

// TestStackLimitThresholds checks the longest subject each pattern
// matches before overflowing a 100000 byte stack, as measured on MySQL
// 8.4 (ICU reads the limit in four-byte units and keeps int64 frames of
// two words, three per group and the loops' data).
func TestStackLimitThresholds(t *testing.T) {
	cases := []struct {
		p, unit string
		want    int
		slack   int // ICU keeps a few more states at the end of these
	}{
		{"^(a)*$", "a", 4997, 0},
		{"^(?:a|b)*$", "a", 6248, 0},
		{"^(a|b)*$", "a", 2498, 0},
		{"^(?:(a)|(b))*$", "a", 1560, 0},
		{"^(?:(a)(b)(c)|x)*$", "abc", 1134, 0},
		{"^(?:ab)*$", "ab", 12497, 0},
		{"^(?:ab)*?$", "ab", 199999, 0},
		{"^(?:(ab))*$", "ab", 4997, 0},
		{"^(a){1,1000000}$", "a", 4164, 0},
		{"^(?:a|b){1,1000000}$", "a", 4165, 0},
		{"^(?:a|b)+$", "a", 6248, 0},
		{"^a*?$", "a", 199999, 0},
		{`^(?:ab)*[cd]*$`, "ab", 8330, 0},
		{`^(?:ab)*.*$`, "ab", 8330, 0},
		{`^(?:ab)*c*$`, "ab", 12497, 0},
		{`^(?:ab)*(?:c*)*$`, "ab", 8329, 1},
		{`^(?:ab)*(?:c){0,5}$`, "ab", 8330, 0},
		{`^(?:ab)*(?:c?){0,5}$`, "ab", 8325, 5},
		{`^(?:ab)*(?>c|)$`, "ab", 12497, 0},
		{`^(?:ab)*(?=c|)$`, "ab", 12496, 0},
		{`^(?:ab)*c*+$`, "ab", 12497, 0},
		{`^(?:ab)*(?:cd)*+$`, "ab", 12497, 0},
		{`^(?:ab)*(?<=b|)$`, "ab", 12496, 0},
		{`^(?:ab)*(?:c|d)?$`, "ab", 12496, 0},
		{`^(?:ab)*c{0,5}$`, "ab", 12497, 0},
		{`^(?:ab)*\w*$`, "ab", 12497, 0},
		{`^(?:ab)*\p{L}*$`, "ab", 8330, 0},
		{`^(?:ab)*(?:cd)*?$`, "ab", 12497, 0},
		{`^(?:ab)*+$`, "ab", 12497, 0},
		{`^(?>(?:ab)*)$`, "ab", 12497, 0},
		{`^(?=(?:ab)*$)`, "ab", 12496, 0},
		{`^[ab]*+$`, "ab", 6248, 0},
		{`^(?:a|b)*+$`, "ab", 4165, 0},
		{`^(?:a*b)*$`, "ab", 6248, 0},
		{`^(?:(?:ab)*)*$`, "ab", 8328, 0},
		{`^(?:ab|cd)*$`, "ab", 6248, 0},
		{`^(?:a(b))*$`, "ab", 4997, 0},
		{`^(?:ab){1,}$`, "ab", 6248, 0},
		{`^(?:ab){0,100000}$`, "ab", 8330, 0},
		{`^(?:ab)+$`, "ab", 12498, 0},
		{`^(?:ab)+?$`, "ab", 199999, 0},
		{`^(?:ab){0,5}(?:ab)*$`, "ab", 8330, 0},
		{`^(?:a?b)*$`, "ab", 6248, 0},
	}
	lim := Limits{StackLimit: 100000}
	for _, c := range cases {
		re, err := Compile(c.p, Options{})
		if err != nil {
			t.Fatal(err)
		}
		lo, hi := 0, 200000
		for hi-lo > 1 {
			m := (lo + hi) / 2
			ms, err := re.FindAll(strings.Repeat(c.unit, m), 0, false, 1, lim)
			if err == nil && len(ms) > 0 {
				lo = m
			} else {
				hi = m
			}
		}
		if lo < c.want-c.slack || lo > c.want+c.slack {
			t.Errorf("%q: matches up to %d units, MySQL %d", c.p, lo, c.want)
		}
	}
}
