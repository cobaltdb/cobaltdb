package icuregex

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
)

// like is REGEXP_LIKE: 1, 0 or the MySQL error code.
func like(t *testing.T, s, pattern string) int {
	t.Helper()
	re, err := Compile(pattern, Options{})
	if err != nil {
		return code(err)
	}
	ok, err := re.MatchString(s, Limits{TimeLimit: 32, StackLimit: 8000000})
	if err != nil {
		return code(err)
	}
	if ok {
		return 1
	}
	return 0
}

func code(err error) int {
	var e *Error
	if errors.As(err, &e) {
		if e.Code == ErrSyntax {
			return int(e.Code)*1000 + e.Char
		}
		return int(e.Code)
	}
	return -1
}

// replace is REGEXP_REPLACE(s, pattern, repl) with $n groups only.
func replace(t *testing.T, s, pattern, repl string, pos int) string {
	t.Helper()
	re, err := Compile(pattern, Options{})
	if err != nil {
		return "E" + itoa(code(err))
	}
	start := len(string([]rune(s)[:pos-1]))
	ms, err := re.FindAll(s, start, false, -1, Limits{TimeLimit: 32, StackLimit: 8000000})
	if err != nil {
		return "E" + itoa(code(err))
	}
	var b strings.Builder
	b.WriteString(s[:start])
	last := start
	for _, m := range ms {
		b.WriteString(s[last:m[0]])
		for i := 0; i < len(repl); i++ {
			if repl[i] == '$' && i+1 < len(repl) && repl[i+1] >= '0' && repl[i+1] <= '9' {
				g := int(repl[i+1] - '0')
				if m[2*g] >= 0 {
					b.WriteString(s[m[2*g]:m[2*g+1]])
				}
				i++
				continue
			}
			b.WriteByte(repl[i])
		}
		last = m[1]
	}
	b.WriteString(s[last:])
	return b.String()
}

func itoa(n int) string {
	if n < 0 {
		return "-" + itoa(-n)
	}
	if n < 10 {
		return string(rune('0' + n))
	}
	return itoa(n/10) + string(rune('0'+n%10))
}

// substr is REGEXP_SUBSTR(s, pattern, pos, occurrence), "NULL" for none.
func substr(t *testing.T, s, pattern string, pos, occ int) string {
	t.Helper()
	re, err := Compile(pattern, Options{})
	if err != nil {
		return "E" + itoa(code(err))
	}
	start := len(string([]rune(s)[:pos-1]))
	ms, err := re.FindAll(s, start, false, occ, Limits{TimeLimit: 32, StackLimit: 8000000})
	if err != nil {
		return "E" + itoa(code(err))
	}
	if len(ms) < occ {
		return "NULL"
	}
	m := ms[occ-1]
	return s[m[0]:m[1]]
}

// instr is REGEXP_INSTR(s, pattern, pos, occurrence): MySQL searches the
// text from pos alone (a region with anchoring, opaque bounds).
func instr(t *testing.T, s, pattern string, pos, occ int) int {
	t.Helper()
	re, err := Compile(pattern, Options{})
	if err != nil {
		return code(err)
	}
	start := len(string([]rune(s)[:pos-1]))
	ms, err := re.FindAll(s, start, true, occ, Limits{TimeLimit: 32, StackLimit: 8000000})
	if err != nil {
		return code(err)
	}
	if len(ms) < occ {
		return 0
	}
	return len([]rune(s[:ms[occ-1][0]])) + 1
}

// TestCaseClosedSetsMatchMySQL checks that (?i) closes each part of a
// set over case before it is negated or combined, as ICU does.
func TestCaseClosedSetsMatchMySQL(t *testing.T) {
	cases := []struct {
		s, pattern string
		want       int
	}{
		{"A", `(?i)[\w--[a]]`, 0},
		{"A", `(?i)[[^a]&&[a-c]]`, 0},
		{"b", `(?i)[[^a]&&[a-c]]`, 1},
		{"B", `(?i)[[^a]&&[a-c]]`, 1},
		{"A", `(?i)[a-c--a]`, 0},
		{"A", `(?i)[a-c--[a]]`, 0},
		{"ſ", `(?i)[A-Z]`, 1},
		{"A", `(?i)[^\W]`, 1},
		{"A", `(?i)[[a-z]--[^A]]`, 1},
		{"a", `(?i)[[a-z]--[^A]]`, 1},
		{"A", `(?i)[^[^a]]`, 1},
		{"B", `(?i)\P{Ll}`, 0},
		{"b", `(?i)\P{Ll}`, 0},
	}
	for _, c := range cases {
		if got := like(t, c.s, c.pattern); got != c.want {
			t.Errorf("REGEXP_LIKE(%q, %q) = %d, want %d", c.s, c.pattern, got, c.want)
		}
	}
}

// TestUnixLinesMatchMySQL checks match_type u (ICU's UNIX_LINES): only
// \n ends a line for . ^ $, while \Z, \R and a dot-all dot keep ICU's
// line terminators.
func TestUnixLinesMatchMySQL(t *testing.T) {
	cases := []struct {
		s, pattern string
		opt        Options
		want       int // REGEXP_INSTR, return_option 0 (start) or 1 (end)
		end        bool
	}{
		{"a\r", `a$`, Options{}, 1, false},
		{"a\r", `a$`, Options{UnixLines: true}, 0, false},
		{"a\n", `a$`, Options{UnixLines: true}, 1, false},
		{"a\r\n", `a$`, Options{UnixLines: true}, 0, false},
		{"a\n\n", `a$`, Options{UnixLines: true}, 0, false},
		{"a\u0085", `a$`, Options{UnixLines: true}, 0, false},
		{"a\rb", `^b`, Options{MultiLine: true, UnixLines: true}, 0, false},
		{"a\rb", `^b`, Options{MultiLine: true}, 3, false},
		{"a\nb", `(?m)^b`, Options{UnixLines: true}, 3, false},
		{"a\rb", `a$`, Options{MultiLine: true, UnixLines: true}, 0, false},
		{"a\rb", `a$`, Options{MultiLine: true}, 1, false},
		{"a\n", `(?-m)a$`, Options{MultiLine: true, UnixLines: true}, 1, false},
		{"a\r", `a\Z`, Options{UnixLines: true}, 1, false},
		{"a\r", `a\R`, Options{UnixLines: true}, 1, false},
		{"\r\n", `.`, Options{DotAll: true, UnixLines: true}, 3, true},
	}
	for _, c := range cases {
		re, err := Compile(c.pattern, c.opt)
		if err != nil {
			t.Fatal(err)
		}
		ms, err := re.FindAll(c.s, 0, true, 1, Limits{})
		if err != nil {
			t.Fatal(err)
		}
		got := 0
		if len(ms) > 0 {
			at := ms[0][0]
			if c.end {
				at = ms[0][1]
			}
			got = len([]rune(c.s[:at])) + 1
		}
		if got != c.want {
			t.Errorf("%q in %q (%+v) = %d, want %d", c.pattern, c.s, c.opt, got, c.want)
		}
	}
	// A dot stops at \r only without u.
	for _, c := range []struct {
		opt  Options
		want int
	}{{Options{UnixLines: true}, 2}, {Options{}, 3}} {
		re, _ := Compile(`.`, c.opt)
		ms, _ := re.FindAll("a\rb", 0, true, 2, Limits{})
		if got := len([]rune("a\rb"[:ms[1][0]])) + 1; got != c.want {
			t.Errorf("second dot in a\\rb (%+v) at %d, want %d", c.opt, got, c.want)
		}
	}
}

func TestInstrMatchesMySQL(t *testing.T) {
	cases := []struct {
		s, pattern string
		pos, occ   int
		want       int
	}{
		{"aXa", `^a`, 3, 1, 3},
		{"aXa", `^a`, 2, 1, 0},
		{"ba", `\ba`, 2, 1, 2},
		{"ba", `(?<=b)a`, 2, 1, 0},
		{"xaXa", `^a`, 2, 1, 2},
		{"xaXa", `a`, 2, 2, 4},
		{"aaa", `a`, 2, 2, 3},
		{"foobar foobaz", `foo(?!bar)`, 1, 1, 8},
		{"abc\n", `$`, 1, 1, 4},
		{"abc\r\n", `$`, 1, 1, 4},
		{"abc", `b*`, 1, 2, 2},
		{"abc", `b*`, 1, 3, 3},
		{"abc", `x*`, 1, 4, 4},
		{"abc", `x*`, 1, 5, 0},
		// ICU counts a back-reference as empty when it works out which
		// characters a match starts with, and misses these matches.
		{"aab", `(?<=(a))\1b`, 1, 1, 0},
		{"xaab", `(?<=(a))\1b`, 1, 1, 0},
		{"aab", `(?=(a))\1ab`, 1, 1, 1},
		{"aab", `(?<=(a))\1`, 1, 1, 2},
		// A full case folding starts a match: 'ß' for "ss", 'ẚ' for "aʾ".
		{"ẚ", `(?i)aʾ`, 1, 1, 1},
		{"xß", `(?i)ss`, 1, 1, 2},
		{"xß", `(?i)s(?:s)`, 1, 1, 0},
		{"xß", `(?i)[s]s`, 1, 1, 0},
		{"1\nSsBa", `(?i:(?i:(?<!a|bc)ß)(?!S(?=Sa*?s)))[\w--[a]]`, 1, 1, 3},
		// A possessive or lazy loop whose turn matches empty runs until
		// the time (or stack) runs out once it must go round again.
		{"b", `(A*)++`, 1, 1, 3699},
		{"b", `(?:\b)*+`, 1, 1, 3699},
		{"sx", `(?:\b)*+x`, 1, 1, 2},
		{"sx", `()()(?:\B)*+x`, 1, 1, 3698},
		{"sx", `()()()(?:(?=x))*+x`, 1, 1, 3699},
		{"sx", `()()()()(?:(?=x))*+x`, 1, 1, 3698},
		{"b", `(?:a?)*?$`, 1, 1, 3699},
		{"b", `(?:a?)+?$`, 1, 1, 3699},
		{"b", `(?:a?){0,}?$`, 1, 1, 2},
		{"b", `(?:a?)*$`, 1, 1, 2},
		{"cxSba\r", `(?>(?<!a))+?`, 1, 2, 2},
		{"b", `(A*){2,}+`, 1, 1, 1},
		// A turn that changes a group is no repeat: \1 matches next time.
		{"\nx1b ", `((?!(?i:\s\w)*\1))*+(?>(?<!b)(?=(?>[a-c&&[^b]]bc)))+`, 1, 1, 0},
		// A dot may start a match anywhere, before \A anchors it.
		{"xß\n ", `(?=[\w--[a]]+?(?>(?<![ab]))++)(?i:\AA(?!S[a-c&&[^b]])).`, 1, 1, 3699},
	}
	for _, c := range cases {
		if got := instr(t, c.s, c.pattern, c.pos, c.occ); got != c.want {
			t.Errorf("REGEXP_INSTR(%q, %q, %d, %d) = %d, want %d", c.s, c.pattern, c.pos, c.occ, got, c.want)
		}
	}
}

// The expectations below are MySQL 8.4.13's results.
var likeCases = []struct {
	s, pattern string
	want       int
}{
	{"abab", `^(ab)\1$`, 1},
	{"abac", `^(ab)\1$`, 0},
	{"aaaa", `^a{1001}$`, 0},
	{strings.Repeat("a", 1001), `^a{1001}$`, 1},
	{"aaa", `a++a`, 0},
	{"ABab", `^(?i:ab)ab$`, 1},
	{"a.b", `a\Qb\E`, 0},
	{"a.b", `a\Q.\Eb`, 1},
	{strings.Repeat("a", 30) + "b", `^(a+)+$`, 3699},
	{"ab", `(?<=a+)b`, 3695},
	{"ab", `(?<=a{1,3})b`, 1},
	{"abc", `\2(a)(b)`, 0},
	{"aa", `(a)\2`, 3694},
	{"a", `(?w)a`, 1},
	{"a", `(?#comment)a`, 1},
	{"abc\n", `abc$`, 1},
	{"abc\r\n", `abc$`, 1},
	{"abc\r", `abc$`, 1},
	{"abc\n\n", `abc$`, 0},
	{"a\rb", `a.b`, 0},
	{"a\nb", `a.b`, 0},
	{"a\u0085b", `a.b`, 0},
	{"a\u2028b", `a.b`, 0},
	{"x\ny", `(?m)x$`, 1},
	{"x\ry", `(?m)x$`, 1},
	{"x\ry", `(?m)^y`, 1},
	{"abc\n", `abc\Z`, 1},
	{"abc\n", `abc\z`, 0},
	{"STRASSE", `(?i)straße`, 1},
	{"straße", `(?i)STRASSE`, 1},
	{"ǅ", `(?i)ǆ`, 1},
	{"K", `(?i)\x{212A}`, 1},
	{"ſ", `(?i)S`, 1},
	{"ab", `(?i)[^A]b`, 0},
	{"abc\x0c", `abc$`, 1},
	{"ab", `[[:alpha:]--[b]]b`, 1},
	{"a b", `(?x)a\ b`, 1},
	{"a b", `(?x)a[ ]b`, 3696},
	{"ab", "(?x)a # c\nb", 1},
	{"ab", `a(?i)B`, 1},
	{"aB", `(a(?i)b)`, 1},
	{"AB", `(a(?i)b)`, 0},
	{"ab", `(?<n>a)(?<n>b)`, 3887},
	{"ab", `(?<1n>a)`, 3688004},
	{"a", `\k<zz>`, 3887},
	{"aaa", `a{,2}`, 3692},
	{"a", `a**`, 3688003},
	{"a", `a{2}{3}`, 3688005},
	{"aaaaaa", `^a{2}{3}$`, 3688006},
	{"a", `(?<=a*)`, 3695},
	{"ab", `(?<=a|bc)b`, 1},
	{"ab", `(?<=(a))b`, 1},
	{"a", `(?`, 3688002},
	{"a", `(?z)a`, 3688003},
	{"a", `(?<`, 3688003},
	{"a", `a{2,1}`, 3693},
	{"a", `\`, 3689},
	{"a", `[a`, 3696},
	{"a", `[z-a]`, 3697},
	{"a", `(a`, 3691},
	{"a", `a)`, 3691},
	{"a", `*a`, 3688001},
	{"a", `a|*`, 3688003},
	{"a", `\p{Foo}`, 3685},
	{"a", `\y`, 0},
	{"y", `\y`, 1},
	{"a", `\X`, 1},
	{"é", `^\X$`, 1},
	{"e\u0301", `^\X$`, 1},
	{"a\r\nb", `a\Rb`, 1},
	{"a\tb", `a\hb`, 1},
	{"a1", `a\d{1001}`, 0},
	{"ab", `a\Kb`, 0},
	{"aKb", `a\Kb`, 1},
	{"aa", `(?|(a)|(b))\1`, 3688003},
	{"ab", `\Gab`, 1},
	{"ab", `\101b`, 3694},
	{"Ab", `\0101b`, 1},
	{"ab", `\x61b`, 1},
	{"ab", `\u0061b`, 1},
	{"ab", `\U00000061b`, 1},
	{"b", `[:alpha:]`, 1},
	{":", `[:alpha:]`, 0},
	{"a", `\pL`, 3685},
	{"a", `\p{^L}`, 3685},
	{"ab", `[a-\w]`, 3688005},
	{"a", `[--a]`, 3688003},
	{"a", `[a--]`, 3688005},
	{"a[b", `[[]`, 3696},
	{"x\ty", `x\ty`, 1},
	{"xay", `x\uy`, 3689},
	{"xay", `x\xy`, 3689},
	{"xay", `x\0y`, 3689},
	{"xay", `x\ky`, 3887},
	{"xay", `x\py`, 3685},
	{"xay", `x\Ny`, 3685},
	{"x8y", `x\8y`, 3694},
	{"xEy", `x\Ey`, 1},
	{"xQy", `x\Qy`, 0},
	{"xGy", `x\Gy`, 0},
	{"xVy", `x\Vy`, 1},
	{"xvy", `x\vy`, 0},
	{"", `a`, 0},
	{"a", ``, 3685},
}

func TestLikeMatchesMySQL(t *testing.T) {
	for _, c := range likeCases {
		if got := like(t, c.s, c.pattern); got != c.want {
			t.Errorf("%q REGEXP %q = %d, want %d", c.s, c.pattern, got, c.want)
		}
	}
}

var replaceCases = []struct {
	s, pattern, repl string
	pos              int
	want             string
}{
	{"aaa bbb", `(\w)\1+`, "<$1>", 1, "<a> <b>"},
	{"abc", `b*`, "-", 1, "-a--c-"},
	{"abc", `x*`, "-", 1, "-a-b-c-"},
	{"aaa", `a`, "b", 2, "abb"},
	{"aaa", `^a`, "b", 2, "aaa"},
	{"abab", `\Gab`, "X", 1, "XX"},
	{"abab", `\Gab`, "X", 3, "abab"},
	{"abc", `(?=b)`, "-", 1, "a-bc"},
	{"aaa", `a*?`, "-", 1, "-a-a-a-"},
	{"aaa", `a|`, "-", 1, "----"},
	{"ab\n", `$`, "X", 1, "abX\nX"},
	{"abc-e", `[[a-z]-[b]]`, "", 1, "b-"},
	{"abc-e&", `[[a-z]&[b]]`, "", 1, "ac-e&"},
	{"abcde", `[a-e&&bcd]`, "", 1, "ae"},
	{"abcde", `[a-e&&bcd--c]`, "", 1, "ace"},
	{"abcde-", `[a-e--bc]`, "", 1, "bc-"},
	{"ab]cde-", `[]a]`, "", 1, "bcde-"},
	{"ab]cde-^", `[^]a]`, "", 1, "a]"},
	{"ab]cde-^", `[\^a]`, "", 1, "b]cde-"},
	{"ab]cde-^", `[a^]`, "", 1, "b]cde-"},
	{"a1B2", `[[:^alpha:]]`, "", 1, "aB"},
	{"a1B2", `[\p{L}]`, "", 1, "12"},
	{"a1B2", `[^\d]`, "", 1, "12"},
	{"a1B2", `\p{gc=Lu}`, "", 1, "a12"},
	{"aαB2", `\p{Script=Greek}`, "", 1, "aB2"},
	{"aαB2", `\p{greek}`, "", 1, "aB2"},
	{"a αB2", `\p{White Space}`, "", 1, "aαB2"},
	{"a αB2", `\p{Alphabetic}`, "", 1, " 2"},
	{"a αB2", `[[:Lu:]]`, "", 1, "a α2"},
	{"a αB2", `[[:word:]]`, "", 1, " "},
	{"a αB2_", `[[:xdigit:]]`, "", 1, " α_"},
	{"a \tB2_", `[[:blank:]]`, "", 1, "aB2_"},
	{"a αB2_", `[a-z[:digit:]]`, "", 1, " αB_"},
	{"a αB2_", `[a-\x{3B1}]`, "", 1, " B2_"},
	{"a-b", `[a\-b]`, "", 1, ""},
	{"a.b", `[.]`, "", 1, "ab"},
	{"a[b", `[\[]`, "", 1, "ab"},
	{"ab", `[\Qa\E]`, "", 1, "b"},
	{"john smith", `(\w+) (\w+)`, "$2, $1", 1, "smith, john"},
}

func TestReplaceMatchesMySQL(t *testing.T) {
	for _, c := range replaceCases {
		if got := replace(t, c.s, c.pattern, c.repl, c.pos); got != c.want {
			t.Errorf("REGEXP_REPLACE(%q, %q, %q, %d) = %q, want %q", c.s, c.pattern, c.repl, c.pos, got, c.want)
		}
	}
}

var substrCases = []struct {
	s, pattern string
	pos, occ   int
	want       string
}{
	{"foobar foobaz", `foo(?=baz)`, 1, 1, "foo"},
	{"price: $42", `(?<=\$)\d+`, 1, 1, "42"},
	{"xa ya", `(?<!x)a`, 1, 1, "a"},
	{"aaab", `a++b`, 1, 1, "aaab"},
	{"aaab", `(?>a+)b`, 1, 1, "aaab"},
	{"Hello World", `(?<w>o)\s*\k<w>`, 1, 1, "NULL"},
	{"xyx", `(?<w>x)y\k<w>`, 1, 1, "xyx"},
	{"aXbXc", `(?x) X  b`, 1, 1, "Xb"},
	{"foo123", `\d{2,}?`, 1, 1, "12"},
	{"ab12", `[[:alpha:]&&[a]]`, 1, 1, "a"},
	{"ab12", `[a-z--[a]]`, 1, 1, "b"},
	{"A-b", `\p{Lu}`, 1, 1, "A"},
	{"aaa", `a{2}+`, 1, 1, "aa"},
	{"line1\nline2", `(?m)^line2$`, 1, 1, "line2"},
	{"xay", `\x{61}`, 1, 1, "a"},
	{"aaa", `(a)\10`, 1, 1, "NULL"},
	{"aa0", `(a)\10`, 1, 1, "aa0"},
	{"abc", `b*`, 1, 2, "b"},
	{"abc", `x*`, 1, 4, ""},
	{"abab", `\Gab`, 1, 2, "ab"},
	{"😀x", `(?<=😀)x`, 1, 1, "x"},
	{"éa", `(?<=\w)a`, 1, 1, "a"},
	{"xab", `(?<=(?=a)a)b`, 1, 1, "b"},
	{"aXa", `^a`, 3, 1, "NULL"},
	{"aXa", `^a`, 2, 1, "NULL"},
	{"ba", `\ba`, 2, 1, "NULL"},
	{"ba", `(?<=b)a`, 2, 1, "a"},
	{"xaXa", `X`, 2, 1, "X"},
}

func TestSubstrMatchesMySQL(t *testing.T) {
	for _, c := range substrCases {
		if got := substr(t, c.s, c.pattern, c.pos, c.occ); got != c.want {
			t.Errorf("REGEXP_SUBSTR(%q, %q, %d, %d) = %q, want %q", c.s, c.pattern, c.pos, c.occ, got, c.want)
		}
	}
}

// sqlText writes s as a case-sensitive MySQL literal.
func sqlText(s string) string {
	if s == "" {
		return "_utf8mb4'' COLLATE utf8mb4_bin"
	}
	return "_utf8mb4 X'" + hex.EncodeToString([]byte(s)) + "' COLLATE utf8mb4_bin"
}

// TestPrintMySQLCases prints the cases as MySQL statements, one per line,
// to measure the expectations again: ICUREGEX_SQL=1 go test -run Print.
func TestPrintMySQLCases(t *testing.T) {
	if os.Getenv("ICUREGEX_SQL") == "" {
		t.Skip("set ICUREGEX_SQL=1")
	}
	for _, c := range likeCases {
		fmt.Printf("SELECT REGEXP_LIKE(%s, %s);\n", sqlText(c.s), sqlText(c.pattern))
	}
	for _, c := range replaceCases {
		fmt.Printf("SELECT HEX(REGEXP_REPLACE(%s, %s, %s, %d));\n", sqlText(c.s), sqlText(c.pattern), sqlText(c.repl), c.pos)
	}
	for _, c := range substrCases {
		fmt.Printf("SELECT IFNULL(HEX(REGEXP_SUBSTR(%s, %s, %d, %d)), 'NULL');\n", sqlText(c.s), sqlText(c.pattern), c.pos, c.occ)
	}
}

// TestPrintEngineResults prints the engine's results in the format of
// the MySQL statements TestPrintMySQLCases writes, to compare them.
func TestPrintEngineResults(t *testing.T) {
	if os.Getenv("ICUREGEX_SQL") == "" {
		t.Skip("set ICUREGEX_SQL=1")
	}
	enc := func(v int) string {
		if v > 3688000 {
			return fmt.Sprintf("E3688@%d", v-3688000)
		}
		if v > 1 {
			return fmt.Sprintf("E%d", v)
		}
		return fmt.Sprint(v)
	}
	str := func(s string) string {
		if strings.HasPrefix(s, "E3") && len(s) >= 5 {
			var v int
			fmt.Sscan(s[1:], &v)
			return enc(v)
		}
		return strings.ToUpper(hex.EncodeToString([]byte(s)))
	}
	for _, c := range likeCases {
		fmt.Println("R", enc(like(t, c.s, c.pattern)))
	}
	for _, c := range replaceCases {
		fmt.Println("R", str(replace(t, c.s, c.pattern, c.repl, c.pos)))
	}
	for _, c := range substrCases {
		r := substr(t, c.s, c.pattern, c.pos, c.occ)
		if r == "NULL" {
			fmt.Println("R NULL")
			continue
		}
		fmt.Println("R", str(r))
	}
}

// TestConcurrentMatching runs one compiled pattern from many goroutines,
// as parallel scans do (run with -race).
func TestConcurrentMatching(t *testing.T) {
	re, err := Compile(`(?i)(\w+)@(\w+)\.com|ß+`, Options{})
	if err != nil {
		t.Fatal(err)
	}
	subjects := []string{"x alice@example.com", "STRASSE", "nothing here", "çağrı@örnek.com"}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				s := subjects[(g+i)%len(subjects)]
				want := s != "nothing here"
				ok, err := re.MatchString(s, Limits{TimeLimit: 32, StackLimit: 8000000})
				if err != nil || ok != want {
					t.Errorf("%q: %v %v", s, ok, err)
					return
				}
				if _, err := re.FindAll(s, 0, false, -1, Limits{}); err != nil {
					t.Error(err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
