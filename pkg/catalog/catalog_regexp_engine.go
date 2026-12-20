package catalog

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/icuregex"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MySQL runs regular expressions on ICU. CobaltDB runs them on
// pkg/icuregex, a backtracking matcher that follows ICU's: its syntax and
// errors, Unicode classes and case folding, how REGEXP_REPLACE and
// REGEXP_INSTR step past empty matches, and where a search runs out of
// time (3699) or stack (3698) under MySQL's default limits.

const (
	// regexpTimeLimit and regexpStackLimit are MySQL 8.4's defaults of
	// @@regexp_time_limit and @@regexp_stack_limit (global variables).
	regexpTimeLimit  = 32
	regexpStackLimit = 8000000
)

var regexpLimits = icuregex.Limits{TimeLimit: regexpTimeLimit, StackLimit: regexpStackLimit}

var (
	errRegexpStackOverflow = errors.New("Overflow in the regular expression backtrack stack.") //nolint:staticcheck // MySQL's message (3698)
	errRegexpTimeOut       = errors.New("Timeout exceeded in regular expression match.")       //nolint:staticcheck // MySQL's message (3699)
)

// regexpKey names a compiled pattern: its text and its flags.
type regexpKey struct {
	pattern string
	opt     icuregex.Options
}

// regexpCache holds compiled patterns for per-row evaluation.
var regexpCache = newBoundedRegexpCache(maxCachedRegexps)

// compileRegexp compiles pattern with opt, through the cache. A pattern
// the query package marked as compared case-insensitively
// (query.RegexpFoldPrefix, from a _ci collation) is compiled so.
func compileRegexp(pattern string, opt icuregex.Options) (*icuregex.Regexp, error) {
	if rest, ok := strings.CutPrefix(pattern, query.RegexpFoldPrefix); ok {
		pattern, opt.CaseInsensitive = rest, true
	}
	key := regexpKey{pattern, opt}
	if re, ok := regexpCache.get(key); ok {
		return re, nil
	}
	re, err := icuregex.Compile(pattern, opt)
	if err != nil {
		return nil, regexpError(err)
	}
	regexpCache.set(key, re)
	return re, nil
}

// regexpError is the catalog's error for an icuregex error, in MySQL's
// wording, which the protocol maps back to its code.
func regexpError(err error) error {
	var e *icuregex.Error
	if !errors.As(err, &e) {
		return err
	}
	switch e.Code {
	case icuregex.ErrIllegalArgument:
		return errRegexpIllegalArgument
	case icuregex.ErrIndexOutOfBound:
		return errRegexpIndexOutOfBound
	case icuregex.ErrSyntax:
		return regexpSyntaxError(e.Line, e.Char)
	case icuregex.ErrBadEscape:
		return errRegexpBadEscape
	case icuregex.ErrUnimplemented:
		return errRegexpUnimplemented
	case icuregex.ErrMismatchedParen:
		return errRegexpMismatchedParen
	case icuregex.ErrBadInterval:
		return errRegexpBadInterval
	case icuregex.ErrMaxLessThanMin:
		return errRegexpMaxLessThanMin
	case icuregex.ErrBadBackRef:
		return errRegexpBadBackRef
	case icuregex.ErrLookBehindLimit:
		return errRegexpLookBehind
	case icuregex.ErrMissingBracket:
		return errRegexpMissingBracket
	case icuregex.ErrInvalidRange:
		return errRegexpInvalidRange
	case icuregex.ErrStackOverflow:
		return errRegexpStackOverflow
	case icuregex.ErrTimeOut:
		return errRegexpTimeOut
	case icuregex.ErrBadGroupName:
		return errRegexpBadGroupName
	}
	return errRegexpIllegalArgument
}

// regexpOptions reads a match_type: c case-sensitive, i case-insensitive
// (the later one wins), m multi-line, n dot matches line terminators, u
// only \n ends a line. Anything else is 1210.
func regexpOptions(fn, matchType string) (icuregex.Options, error) {
	var opt icuregex.Options
	for _, c := range matchType {
		switch c {
		case 'c':
			opt.CaseInsensitive = false
		case 'i':
			opt.CaseInsensitive = true
		case 'm':
			opt.MultiLine = true
		case 'n':
			opt.DotAll = true
		case 'u':
			opt.UnixLines = true
		default:
			return opt, errRegexpArguments(fn, "")
		}
	}
	return opt, nil
}

// regexpMatches reports whether pattern matches somewhere in s.
func regexpMatches(s, pattern string, opt icuregex.Options) (bool, error) {
	re, err := compileRegexp(pattern, opt)
	if err != nil {
		return false, err
	}
	ok, err := re.MatchString(s, regexpLimits)
	if err != nil {
		return false, regexpError(err)
	}
	return ok, nil
}

// regexpReplacePart is a piece of a replacement: literal text, or a
// group (group >= 0).
type regexpReplacePart struct {
	text  string
	group int
}

// regexpReplacement reads a REGEXP_REPLACE replacement, written in ICU's
// syntax: a backslash makes the next character literal ('a\\b' is ab,
// '\\$1' a dollar and 1; a trailing one is dropped), $n names the longest
// group number that exists ($10 with one group is group 1 and 0; a group
// past them is 3686) and ${name} a named group; any other $ is 3887, as
// in MySQL.
func regexpReplacement(repl string, re *icuregex.Regexp) ([]regexpReplacePart, error) {
	if !strings.ContainsAny(repl, "\\$") {
		return []regexpReplacePart{{text: repl, group: -1}}, nil
	}
	groups := re.NumSubexp()
	var parts []regexpReplacePart
	var lit strings.Builder
	flush := func() {
		if lit.Len() > 0 {
			parts = append(parts, regexpReplacePart{text: lit.String(), group: -1})
			lit.Reset()
		}
	}
	rs := []rune(repl)
	for i := 0; i < len(rs); i++ {
		switch c := rs[i]; {
		case c == '\\':
			if i+1 < len(rs) {
				i++
				lit.WriteRune(rs[i])
			}
		case c == '$':
			switch {
			case i+1 < len(rs) && rs[i+1] >= '0' && rs[i+1] <= '9':
				n := int(rs[i+1] - '0')
				i++
				for i+1 < len(rs) && rs[i+1] >= '0' && rs[i+1] <= '9' && n*10+int(rs[i+1]-'0') <= groups {
					n = n*10 + int(rs[i+1]-'0')
					i++
				}
				if n > groups {
					return nil, errRegexpIndexOutOfBound
				}
				flush()
				parts = append(parts, regexpReplacePart{group: n})
			case i+1 < len(rs) && rs[i+1] == '{':
				end := strings.IndexRune(string(rs[i+2:]), '}')
				if end < 0 {
					return nil, errRegexpBadGroupName
				}
				name := string(rs[i+2:])[:end]
				n := re.SubexpIndex(name)
				if n < 0 {
					return nil, errRegexpBadGroupName
				}
				flush()
				parts = append(parts, regexpReplacePart{group: n})
				i += 2 + len([]rune(name))
			default:
				return nil, errRegexpBadGroupName
			}
		default:
			lit.WriteRune(c)
		}
	}
	flush()
	return parts, nil
}

// expandReplacement writes the replacement for match m (byte offsets of
// the match and its groups in s).
func expandReplacement(b *strings.Builder, s string, m []int, parts []regexpReplacePart) {
	for _, p := range parts {
		if p.group < 0 {
			b.WriteString(p.text)
			continue
		}
		if lo, hi := m[2*p.group], m[2*p.group+1]; lo >= 0 {
			b.WriteString(s[lo:hi])
		}
	}
}

// regexpReplace is REGEXP_REPLACE: matching starts at character pos (the
// text before it still seen by ^, \b and look-behind), occurrence 0
// replaces every match from there and n only the n-th.
func regexpReplace(str, pattern, replacement string, pos, occ int, opt icuregex.Options) (interface{}, error) {
	re, err := compileRegexp(pattern, opt)
	if err != nil {
		return nil, err
	}
	start, ok := runeOffset(str, pos)
	if !ok {
		return nil, errRegexpIndexOutOfBound
	}
	n := -1
	if occ > 0 {
		n = occ
	}
	ms, err := re.FindAll(str, start, false, n, regexpLimits)
	if err != nil {
		return nil, regexpError(err)
	}
	if len(ms) == 0 || occ > len(ms) {
		return str, nil
	}
	parts, err := regexpReplacement(replacement, re)
	if err != nil {
		return nil, err
	}
	if occ > 0 {
		ms = ms[occ-1:]
	}
	var b strings.Builder
	last := 0
	for _, m := range ms {
		b.WriteString(str[last:m[0]])
		expandReplacement(&b, str, m, parts)
		last = m[1]
	}
	b.WriteString(str[last:])
	return b.String(), nil
}

// runeOffset is the byte offset of character pos (1-based) of s; false
// when pos is past the character after the last.
func runeOffset(s string, pos int) (int, bool) {
	offset := 0
	for i := 1; i < pos; i++ {
		if offset >= len(s) {
			return 0, false
		}
		_, size := utf8.DecodeRuneInString(s[offset:])
		offset += size
	}
	return offset, true
}

type boundedRegexpCache struct {
	mu    sync.Mutex
	limit int
	order []regexpKey
	items map[regexpKey]*icuregex.Regexp
}

func newBoundedRegexpCache(limit int) *boundedRegexpCache {
	return &boundedRegexpCache{
		limit: limit,
		order: make([]regexpKey, 0, limit),
		items: make(map[regexpKey]*icuregex.Regexp),
	}
}

func (c *boundedRegexpCache) get(key regexpKey) (*icuregex.Regexp, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	re, ok := c.items[key]
	return re, ok
}

func (c *boundedRegexpCache) set(key regexpKey, value *icuregex.Regexp) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.items[key]; exists {
		c.items[key] = value
		return
	}
	c.evictIfFull()
	c.items[key] = value
	c.order = append(c.order, key)
}

func (c *boundedRegexpCache) evictIfFull() {
	if c.limit <= 0 {
		clear(c.items)
		c.order = c.order[:0]
		return
	}
	for len(c.items) >= c.limit && len(c.order) > 0 {
		key := c.order[0]
		copy(c.order, c.order[1:])
		c.order = c.order[:len(c.order)-1]
		delete(c.items, key)
	}
}

// regexpSyntaxError is ICU's 3688 at a 1-based line and character of the
// pattern.
func regexpSyntaxError(line, char int) error {
	return fmt.Errorf("Syntax error in regular expression on line %s, character %s.", strconv.Itoa(line), strconv.Itoa(char)) //nolint:staticcheck // MySQL's message (3688)
}
