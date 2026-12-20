// Package icuregex is a backtracking regular expression engine with
// ICU's syntax and matching rules, the library MySQL 8 runs REGEXP,
// REGEXP_LIKE, REGEXP_INSTR, REGEXP_SUBSTR and REGEXP_REPLACE with.
//
// Go's regexp package cannot run what needs backtracking (back-references,
// look-around, atomic groups, possessive quantifiers) and differs from ICU
// in details: ICU's . and $ know every line terminator, its \w, \b and
// POSIX classes are Unicode, sets support && and -- operators, and
// case-insensitive literals use full case folding ('ß' matches 'ss').
// Matching is bounded like ICU's: a step budget (MySQL's
// regexp_time_limit) and a backtrack stack budget (regexp_stack_limit).
package icuregex

import (
	"fmt"
	"sync"
	"unicode/utf8"
)

// ErrorCode is the MySQL error code of a regular expression failure.
type ErrorCode int

// The MySQL errors (3685-3699, 3887) for ICU's regular expression errors.
const (
	ErrIllegalArgument ErrorCode = 3685
	ErrIndexOutOfBound ErrorCode = 3686
	ErrSyntax          ErrorCode = 3688
	ErrBadEscape       ErrorCode = 3689
	ErrUnimplemented   ErrorCode = 3690
	ErrMismatchedParen ErrorCode = 3691
	ErrBadInterval     ErrorCode = 3692
	ErrMaxLessThanMin  ErrorCode = 3693
	ErrBadBackRef      ErrorCode = 3694
	ErrLookBehindLimit ErrorCode = 3695
	ErrMissingBracket  ErrorCode = 3696
	ErrInvalidRange    ErrorCode = 3697
	ErrStackOverflow   ErrorCode = 3698
	ErrTimeOut         ErrorCode = 3699
	ErrBadGroupName    ErrorCode = 3887
)

// Error is a compile or match failure; Line and Char locate a syntax
// error (1-based), as ICU reports it.
type Error struct {
	Code       ErrorCode
	Line, Char int
}

func (e *Error) Error() string {
	if e.Code == ErrSyntax {
		return fmt.Sprintf("syntax error in regular expression on line %d, character %d", e.Line, e.Char)
	}
	return fmt.Sprintf("regular expression error %d", int(e.Code))
}

// Options are the compile flags MySQL's match_type and collations set.
type Options struct {
	CaseInsensitive bool // i
	MultiLine       bool // m
	DotAll          bool // n (ICU's s)
	UnixLines       bool // u: only \n ends a line for . ^ $ (not \Z or \R)
}

// Limits bound one search. Zero values mean no limit.
type Limits struct {
	// TimeLimit is MySQL's regexp_time_limit: the search fails with
	// ErrTimeOut after about TimeLimit * 10000 backtrack points, as ICU
	// counts its time in state saves.
	TimeLimit int
	// StackLimit is MySQL's regexp_stack_limit in bytes.
	StackLimit int
}

// Regexp is a compiled pattern. It is safe for concurrent use.
type Regexp struct {
	prog      []inst
	matchers  []inst
	nslots    int
	ncap      int
	names     map[string]int
	anchor    int        // anchorStart or anchorLine: where matches may start
	lineStart assertKind // the ^ of anchorLine
	minLen    int        // the shortest match
	frame     int        // the int64s in one of ICU's stack frames
	pool      sync.Pool
	startSet  *charSet // the characters every match starts with, if known
}

// Compile parses pattern with ICU's syntax.
func Compile(pattern string, opt Options) (*Regexp, error) {
	ast, p, err := parse(pattern, flags{i: opt.CaseInsensitive, m: opt.MultiLine, s: opt.DotAll, u: opt.UnixLines})
	if err != nil {
		return nil, err
	}
	c := &compiler{nslots: 2 * (p.ncap + 1)}
	c.emit(inst{op: opSave, x: 0})
	if err := c.compile(ast); err != nil {
		return nil, err
	}
	c.emit(inst{op: opSave, x: 1})
	c.emit(inst{op: opMatch})
	re := &Regexp{prog: c.prog, matchers: c.matchers, nslots: c.nslots, ncap: p.ncap, names: p.names}
	re.anchor, re.lineStart, _ = anchoredStart(ast)
	re.frame = 2 + 3*p.ncap + c.frameExtra
	re.minLen = icuMinLen(ast)
	if re.minLen > 0 {
		if set, empty, ok := firstChars(ast); ok && !empty {
			re.startSet = set
		}
	}
	return re, nil
}

const (
	anchorNone  = iota
	anchorStart // ^ or \A first: only the region start is tried
	anchorLine  // (?m)^ first: only line starts are tried
)

// anchoredStart reports how n's matches are anchored, as ICU's
// matchStartType does: zero-width assertions and look-arounds before ^
// leave it first. transparent reports that n matches empty only.
func anchoredStart(n *node) (int, assertKind, bool) {
	switch n.kind {
	case nEmpty, nLook:
		return anchorNone, 0, true
	case nAssert:
		switch n.assert {
		case aCaret, aBeginText:
			return anchorStart, 0, false
		case aCaretM, aCaretMD:
			return anchorLine, n.assert, false
		}
		return anchorNone, 0, true
	case nGroup, nAtomic:
		return anchoredStart(n.sub[0])
	case nConcat:
		for _, s := range n.sub {
			k, a, t := anchoredStart(s)
			if k != anchorNone {
				return k, a, false
			}
			if !t {
				return anchorNone, 0, false
			}
		}
		return anchorNone, 0, true
	}
	return anchorNone, 0, false
}

// firstChars returns the characters a match of n can start with; empty
// reports that n can match without taking text, ok false that the set
// is unknown.
//
// ICU counts a back-reference as empty here, so a match starting with
// the referenced text is not found: '(?<=(a))\1b' finds nothing in
// 'aab'. MySQL gives that result too.
func firstChars(n *node) (*charSet, bool, bool) {
	switch n.kind {
	case nEmpty, nAssert, nLook, nBackref:
		return &charSet{}, true, true
	case nLit:
		if n.fold {
			return foldFirstChars(n.runes[0])
		}
		return runesSet(n.runes[0]), false, true
	case nSet:
		if n.neg {
			return n.set.complement(), false, true
		}
		return n.set, false, true
	case nAny:
		// ICU lets a dot start a match anywhere, line terminators too.
		return nil, false, false
	case nLineBreak:
		return lineTermSet, false, true
	case nGroup, nAtomic:
		return firstChars(n.sub[0])
	case nConcat:
		acc := &charSet{}
		for _, c := range n.sub {
			s, e, ok := firstChars(c)
			if !ok {
				return nil, false, false
			}
			acc.addSet(s)
			if !e {
				return acc.normalize(), false, true
			}
		}
		return acc.normalize(), true, true
	case nAlt:
		acc := &charSet{}
		empty := false
		for _, c := range n.sub {
			s, e, ok := firstChars(c)
			if !ok {
				return nil, false, false
			}
			acc.addSet(s)
			empty = empty || e
		}
		return acc.normalize(), empty, true
	case nRepeat:
		s, e, ok := firstChars(n.sub[0])
		if !ok {
			return nil, false, false
		}
		return s, e || n.min == 0, true
	}
	return nil, false, false
}

// foldFirstChars is what ICU's findCaseInsensitiveStarters gives for
// c: its case closure and the characters whose full case folding starts
// with it ('ß' for 's').
func foldFirstChars(c rune) (*charSet, bool, bool) {
	set := closeOver(runesSet(c))
	f := canonFold(c)
	if full, ok := fullFolds[c]; ok {
		// A match starts with the first character of c's folding.
		x, _ := utf8.DecodeRuneInString(full)
		f = canonFold(x)
		set.addSet(closeOver(runesSet(x)))
	}
	for r, s := range fullFolds {
		if x, _ := utf8.DecodeRuneInString(s); canonFold(x) == f {
			set.addRange(r, r)
		}
	}
	return set.normalize(), false, true
}

// NumSubexp is the number of capture groups.
func (re *Regexp) NumSubexp() int { return re.ncap }

// SubexpIndex is the number of the group of that name, or -1.
func (re *Regexp) SubexpIndex(name string) int {
	if n, ok := re.names[name]; ok {
		return n
	}
	return -1
}

// text is a subject in code points with their byte offsets.
type text struct {
	s     string
	in    []rune
	ascii bool
	offs  []int // byte offset of each position, made on first use
}

// reset makes t the text of s, reusing its buffers.
func (t *text) reset(s string) {
	t.s, t.ascii, t.offs = s, true, t.offs[:0]
	in := t.in[:0]
	for i := 0; i < len(s); {
		c := rune(s[i])
		if c < utf8.RuneSelf {
			i++
		} else {
			t.ascii = false
			var n int
			c, n = utf8.DecodeRuneInString(s[i:])
			i += n
		}
		in = append(in, c)
	}
	t.in = in
}

// byteOffsets turns code point positions into byte offsets in place.
func (t *text) byteOffsets(m []int) {
	if t.ascii {
		return
	}
	if len(t.offs) == 0 {
		off := 0
		for _, c := range t.in {
			t.offs = append(t.offs, off)
			off += utf8.RuneLen(c)
		}
		t.offs = append(t.offs, off)
	}
	for k, v := range m {
		if v >= 0 {
			m[k] = t.offs[v]
		}
	}
}

// MatchString reports whether pattern matches somewhere in s.
func (re *Regexp) MatchString(s string, lim Limits) (bool, error) {
	m := re.getMachine(s, lim)
	slots, err := m.find(0, 0)
	re.putMachine(m)
	return slots != nil, err
}

// FindAll returns up to n matches (all when n < 0) of the subject's
// suffix from byte offset start, each as byte offsets of the match and
// its groups (-1 for groups that did not take part), iterating as ICU's
// find() does: after an empty match the next search starts one
// character later, after another one at its end (an empty match right
// after a match counts). With region, the subject is s[start:] alone
// (MySQL's REGEXP_INSTR and REGEXP_SUBSTR); otherwise the text before
// start stays visible to ^, \b and look-behind (REGEXP_REPLACE).
func (re *Regexp) FindAll(s string, start int, region bool, n int, lim Limits) ([][]int, error) {
	base := 0
	if region {
		s = s[start:]
		base, start = start, 0
	}
	from := utf8.RuneCountInString(s[:start])
	m := re.getMachine(s, lim)
	defer re.putMachine(m)
	t := m.t
	var out [][]int
	gpos := from
	if !region && from > 0 {
		gpos = -1 // \G only at the text's start, which reset() leaves
	}
	for pos := from; pos <= len(t.in) && (n < 0 || len(out) < n); {
		slots, err := m.find(pos, gpos)
		if err != nil {
			return nil, err
		}
		if slots == nil {
			break
		}
		res := append([]int(nil), slots[:2*(re.ncap+1)]...)
		s0, e0 := res[0], res[1]
		t.byteOffsets(res)
		if base > 0 {
			for k := range res {
				if res[k] >= 0 {
					res[k] += base
				}
			}
		}
		out = append(out, res)
		gpos = e0
		if e0 > s0 {
			pos = e0
		} else {
			pos = e0 + 1
		}
	}
	return out, nil
}
