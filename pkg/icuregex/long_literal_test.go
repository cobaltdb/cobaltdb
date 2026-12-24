package icuregex

import (
	"strings"
	"testing"
	"time"
)

// A long literal pattern compiles and matches in linear time:
// REGEXP SPACE(6382179) compiled for hours (mergeLiterals copied the run
// at every literal).
func TestLongLiteralPatternIsLinear(t *testing.T) {
	start := time.Now()
	pattern := strings.Repeat(" ", 1<<20)
	re, err := Compile(pattern, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if matched(t, re, "çğ") {
		t.Error("a million spaces matched 'çğ'")
	}
	if !matched(t, re, pattern+"x") {
		t.Error("the pattern did not match itself")
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Errorf("took %v", d)
	}
}

func matched(t *testing.T, re *Regexp, s string) bool {
	t.Helper()
	ok, err := re.MatchString(s, Limits{TimeLimit: 32, StackLimit: 8000000})
	if err != nil {
		t.Fatal(err)
	}
	return ok
}
