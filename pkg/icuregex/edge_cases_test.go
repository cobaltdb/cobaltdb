package icuregex

import (
	"errors"
	"strings"
	"testing"
)

func TestRegexpSubexpAndErrorFormatting(t *testing.T) {
	re, err := Compile(`(?<year>\d{4})-(?<month>\d{2})-(\d{2})`, Options{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if got := re.NumSubexp(); got != 3 {
		t.Fatalf("NumSubexp() = %d, want 3", got)
	}
	if idx := re.SubexpIndex("year"); idx != 1 {
		t.Fatalf("SubexpIndex(year) = %d, want 1", idx)
	}
	if idx := re.SubexpIndex("month"); idx != 2 {
		t.Fatalf("SubexpIndex(month) = %d, want 2", idx)
	}
	if idx := re.SubexpIndex("missing"); idx != -1 {
		t.Fatalf("SubexpIndex(missing) = %d, want -1", idx)
	}
	if idx := re.SubexpIndex(""); idx != -1 {
		t.Fatalf("SubexpIndex(empty) = %d, want -1", idx)
	}

	_, err = Compile(`(unclosed`, Options{})
	if err == nil {
		t.Fatal("expected compile error for unclosed group")
	}
	var reErr *Error
	if !errors.As(err, &reErr) {
		t.Fatalf("expected *Error, got %T", err)
	}
	if msg := reErr.Error(); msg == "" {
		t.Fatal("expected non-empty Error() message")
	}
}

func TestUnicodePropertyClassesAndEscapes(t *testing.T) {
	cases := []struct {
		pattern string
		opt     Options
		input   string
		want    bool
	}{
		{`^\p{L}+$`, Options{}, "MerhabaDünya", true},
		{`^\p{L}+$`, Options{}, "abc123", false},
		{`^\p{Nd}+$`, Options{}, "0123456789", true},
		{`^\P{Nd}+$`, Options{}, "abc!@#", true},
		{`^\P{Nd}+$`, Options{}, "abc1", false},
		{`^\p{Upper}+$`, Options{}, "ABCÇĞİÖŞÜ", true},
		{`^\p{Lower}+$`, Options{}, "abcçğıöşü", true},
		{`^\p{ASCII}+$`, Options{}, "Hello_123!", true},
		{`^\p{ASCII}+$`, Options{}, "café", false},
		{`^\p{Greek}+$`, Options{}, "αβγΔΩ", true},
		{`^\p{Greek}+$`, Options{}, "abc", false},
		{`\x41\x{1F600}`, Options{}, "A😀", true},
		{`\u0041\U0001F600`, Options{}, "A😀", true},
		{`\a\e\f\n\r\t`, Options{}, "\a\x1b\f\n\r\t", true},
		{`\cA`, Options{}, "\x01", true},
		{`^[\x41-\x5A\u0030-\u0039]+$`, Options{}, "A0Z9", true},
		{`^[\p{Nd}&&[0-5]]+$`, Options{}, "012345", true},
		{`^[\p{Nd}&&[0-5]]+$`, Options{}, "012346", false},
		{`^[[a-z]--[aeiou]]+$`, Options{}, "bcdfg", true},
		{`^[[a-z]--[aeiou]]+$`, Options{}, "abc", false},
		{`^istanbul$`, Options{CaseInsensitive: true}, "ISTANBUL", true},
		{`^αβγ$`, Options{CaseInsensitive: true}, "ΑΒΓ", true},
	}

	for _, tc := range cases {
		re, err := Compile(tc.pattern, tc.opt)
		if err != nil {
			t.Fatalf("Compile(%q): %v", tc.pattern, err)
		}
		got, err := re.MatchString(tc.input, Limits{})
		if err != nil {
			t.Fatalf("MatchString(%q, %q): %v", tc.pattern, tc.input, err)
		}
		if got != tc.want {
			t.Errorf("MatchString(%q, %q) = %v, want %v", tc.pattern, tc.input, got, tc.want)
		}
	}
}

func TestInvalidPatternsAndEscapesRejected(t *testing.T) {
	badPatterns := []string{
		`\p{NoSuchProperty123}`,
		`\xZZ`,
		`\x{}`,
		`\u12`,
		`\U1234`,
		`[z-a]`,
		`[unterminated`,
		`(?<bad name>a)`,
		`*abc`,
		`a{5,2}`,
	}
	for _, pat := range badPatterns {
		if _, err := Compile(pat, Options{}); err == nil {
			t.Errorf("expected Compile(%q) to fail, but it succeeded", pat)
		}
	}
}

func TestReDoSTimeLimitEnforced(t *testing.T) {
	re, err := Compile(`^(a+)+$`, Options{})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	evil := strings.Repeat("a", 30) + "!"
	_, err = re.MatchString(evil, Limits{TimeLimit: 1})
	if err == nil {
		t.Fatal("expected timeout error on catastrophic backtracking pattern")
	}
}
