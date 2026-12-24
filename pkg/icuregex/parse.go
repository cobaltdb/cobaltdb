package icuregex

import (
	"strings"
	"unicode"
)

// nodeKind is the kind of a parsed pattern node.
type nodeKind int

const (
	nEmpty     nodeKind = iota
	nLit                // runes, matched in sequence
	nSet                // set, neg
	nAny                // any character but a line terminator (dotAll: any)
	nAssert             // assert
	nGroup              // cap (0: not capturing), sub[0]
	nConcat             // sub
	nAlt                // sub
	nRepeat             // min, max (-1: unbounded), greedy, possessive, sub[0]
	nBackref            // cap
	nLook               // behind, neg, sub[0]
	nAtomic             // sub[0]
	nGrapheme           // \X
	nLineBreak          // \R
)

// assertKind is a zero-width assertion.
type assertKind int

const (
	aCaret     assertKind = iota // ^ without (?m): start of the text
	aCaretM                      // ^ with (?m)
	aDollar                      // $ without (?m), and \Z
	aDollarM                     // $ with (?m)
	aBeginText                   // \A
	aEndText                     // \z
	aWordB                       // \b
	aNotWordB                    // \B
	aPrevMatch                   // \G
	aCaretMD                     // ^ with (?m), Unix lines
	aDollarD                     // $ without (?m), Unix lines
	aDollarMD                    // $ with (?m), Unix lines
)

type node struct {
	kind       nodeKind
	runes      []rune
	set        *charSet
	neg        bool
	fold       bool // case-insensitive (literals, sets, back-references)
	dotAll     bool
	unix       bool // a dot that stops only at \n
	assert     assertKind
	cap        int
	min, max   int
	greedy     bool
	possessive bool
	behind     bool
	sub        []*node
	spin       bool   // a possessive star or plus: ICU never leaves it on an empty iteration
	braces     bool   // the quantifier was written {m,n}
	static     bool   // a class escape (\w, \d, ...): ICU does not run its loops as one step
	name       string // a named back-reference until resolved
	pos        int    // pattern position, for errors found after parsing
}

// flags are the pattern options ICU's inline (?imswx) set.
type flags struct {
	i, m, s, w, x bool
	u             bool // MySQL's match_type u (ICU's UNIX_LINES): only \n ends a line for . ^ $
}

type parser struct {
	src     []rune
	pos     int
	fl      flags
	ncap    int
	names   map[string]int
	refs    []*node // back-references, checked once every group is known
	hasLook bool
}

// errAt is a syntax error (3688) at the character at index i.
func (p *parser) errAt(i int) *Error {
	if i >= len(p.src) {
		i = len(p.src) - 1
	}
	if i < 0 {
		i = 0
	}
	line, char := 1, 1
	for _, c := range p.src[:i] {
		if c == '\n' {
			line++
			char = 1
		} else {
			char++
		}
	}
	return &Error{Code: ErrSyntax, Line: line, Char: char}
}

func (p *parser) eof() bool { return p.pos >= len(p.src) }

func (p *parser) peek() rune {
	if p.pos < len(p.src) {
		return p.src[p.pos]
	}
	return -1
}

func (p *parser) peekAt(k int) rune {
	if p.pos+k < len(p.src) {
		return p.src[p.pos+k]
	}
	return -1
}

// skipSpace skips white space and # comments in (?x) mode.
func (p *parser) skipSpace() {
	if !p.fl.x {
		return
	}
	for !p.eof() {
		c := p.peek()
		switch {
		case c == '#':
			for !p.eof() && p.peek() != '\n' {
				p.pos++
			}
		case unicode.Is(unicode.White_Space, c):
			p.pos++
		default:
			return
		}
	}
}

func parse(pattern string, fl flags) (*node, *parser, error) {
	p := &parser{src: []rune(pattern), fl: fl, names: map[string]int{}}
	if len(p.src) == 0 {
		return nil, nil, &Error{Code: ErrIllegalArgument}
	}
	n, err := p.parseAlt()
	if err != nil {
		return nil, nil, err
	}
	if !p.eof() {
		// Only an unmatched ')' stops the top level.
		return nil, nil, &Error{Code: ErrMismatchedParen}
	}
	for _, r := range p.refs {
		if r.name != "" {
			c, ok := p.names[r.name]
			if !ok {
				return nil, nil, &Error{Code: ErrBadGroupName}
			}
			r.cap = c
		}
		if r.cap > p.ncap {
			return nil, nil, &Error{Code: ErrBadBackRef}
		}
	}
	return n, p, nil
}

func (p *parser) parseAlt() (*node, error) {
	var alts []*node
	for {
		c, err := p.parseConcat()
		if err != nil {
			return nil, err
		}
		alts = append(alts, c)
		if p.peek() != '|' {
			break
		}
		p.pos++
	}
	if len(alts) == 1 {
		return alts[0], nil
	}
	return &node{kind: nAlt, sub: alts}, nil
}

func (p *parser) parseConcat() (*node, error) {
	var items []*node
	for {
		p.skipSpace()
		if p.eof() || p.peek() == '|' || p.peek() == ')' {
			break
		}
		start := p.pos
		atom, err := p.parseAtom()
		if err != nil {
			return nil, err
		}
		if atom == nil {
			continue // a comment or a flag group
		}
		atom, err = p.parseQuantifiers(atom, start)
		if err != nil {
			return nil, err
		}
		items = append(items, atom)
	}
	switch len(items) {
	case 0:
		return &node{kind: nEmpty}, nil
	case 1:
		return items[0], nil
	}
	return &node{kind: nConcat, sub: mergeLiterals(items)}, nil
}

// mergeLiterals joins adjacent single literals of the same case mode. A
// run is copied once and then appended to in place: copying it at every
// literal made a long pattern quadratic (REGEXP SPACE(6382179) compiled
// for hours, holding the catalog's read lock).
func mergeLiterals(items []*node) []*node {
	out := items[:0]
	owned := false // out's last node is a merged copy made here
	for _, it := range items {
		if it.kind == nLit && len(out) > 0 {
			last := out[len(out)-1]
			if last.kind == nLit && last.fold == it.fold {
				if !owned {
					merged := *last
					merged.runes = append([]rune(nil), last.runes...)
					last = &merged
					out[len(out)-1] = last
					owned = true
				}
				last.runes = append(last.runes, it.runes...)
				continue
			}
		}
		out = append(out, it)
		owned = false
	}
	return out
}

func isQuantifierStart(c rune) bool {
	return c == '*' || c == '+' || c == '?' || c == '{'
}

// parseQuantifiers applies the quantifier after atom, if any. A second
// quantifier is a syntax error, as in ICU.
func (p *parser) parseQuantifiers(atom *node, start int) (*node, error) {
	p.skipSpace()
	if p.eof() || !isQuantifierStart(p.peek()) {
		return atom, nil
	}
	min, max := 0, -1
	braces := p.peek() == '{'
	switch p.peek() {
	case '*':
		p.pos++
	case '+':
		min = 1
		p.pos++
	case '?':
		max = 1
		p.pos++
	case '{':
		lo, hi, err := p.parseInterval()
		if err != nil {
			return nil, err
		}
		min, max = lo, hi
	}
	greedy, possessive := true, false
	switch p.peek() {
	case '?':
		greedy = false
		p.pos++
	case '+':
		possessive = true
		p.pos++
	}
	p.skipSpace()
	if !p.eof() && isQuantifierStart(p.peek()) {
		return nil, p.errAt(p.pos)
	}
	// A quantifier applies to the last character of a literal run.
	if atom.kind == nLit && len(atom.runes) > 1 {
		head := &node{kind: nLit, runes: atom.runes[:len(atom.runes)-1], fold: atom.fold}
		last := &node{kind: nLit, runes: atom.runes[len(atom.runes)-1:], fold: atom.fold}
		rep := &node{kind: nRepeat, min: min, max: max, greedy: greedy, possessive: possessive, braces: braces, sub: []*node{last}}
		return &node{kind: nConcat, sub: []*node{head, rep}}, nil
	}
	return &node{kind: nRepeat, min: min, max: max, greedy: greedy, possessive: possessive, braces: braces, sub: []*node{atom}}, nil
}

const maxInterval = 1<<31 - 1

func (p *parser) parseInterval() (int, int, error) {
	at := p.pos
	p.pos++ // {
	readNum := func() (int, bool) {
		n, digits := 0, 0
		for !p.eof() && p.peek() >= '0' && p.peek() <= '9' {
			n = n*10 + int(p.peek()-'0')
			if n > maxInterval {
				n = maxInterval
			}
			digits++
			p.pos++
		}
		return n, digits > 0
	}
	if at == 0 {
		return 0, 0, p.errAt(0)
	}
	lo, ok := readNum()
	if !ok {
		return 0, 0, &Error{Code: ErrBadInterval}
	}
	hi := lo
	if p.peek() == ',' {
		p.pos++
		if n, ok := readNum(); ok {
			hi = n
		} else {
			hi = -1
		}
	}
	if p.peek() != '}' {
		return 0, 0, &Error{Code: ErrBadInterval}
	}
	p.pos++
	if hi >= 0 && hi < lo {
		return 0, 0, &Error{Code: ErrMaxLessThanMin}
	}
	return lo, hi, nil
}

// parseAtom parses one atom; nil for a comment or a flag setting.
func (p *parser) parseAtom() (*node, error) {
	c := p.peek()
	switch c {
	case '*', '+', '?', '{':
		at := p.pos
		if c == '{' && p.pos > 0 {
			_, _, err := p.parseInterval()
			if err != nil {
				return nil, err
			}
		}
		return nil, p.errAt(at)
	case '(':
		return p.parseGroup()
	case '[':
		set, neg, err := p.parseSet()
		if err != nil {
			return nil, err
		}
		return &node{kind: nSet, set: set, neg: neg}, nil
	case '.':
		p.pos++
		return &node{kind: nAny, dotAll: p.fl.s, unix: p.fl.u}, nil
	case '^':
		p.pos++
		switch {
		case p.fl.m && p.fl.u:
			return &node{kind: nAssert, assert: aCaretMD}, nil
		case p.fl.m:
			return &node{kind: nAssert, assert: aCaretM}, nil
		}
		return &node{kind: nAssert, assert: aCaret}, nil
	case '$':
		p.pos++
		switch {
		case p.fl.m && p.fl.u:
			return &node{kind: nAssert, assert: aDollarMD}, nil
		case p.fl.m:
			return &node{kind: nAssert, assert: aDollarM}, nil
		case p.fl.u:
			return &node{kind: nAssert, assert: aDollarD}, nil
		}
		return &node{kind: nAssert, assert: aDollar}, nil
	case '\\':
		return p.parseEscape()
	}
	p.pos++
	return p.lit(c), nil
}

// closed is s closed over case when (?i) is in effect.
func (p *parser) closed(s *charSet) *charSet {
	if p.fl.i {
		return closeOver(s)
	}
	return s
}

func (p *parser) lit(c rune) *node {
	return &node{kind: nLit, runes: []rune{c}, fold: p.fl.i}
}

func (p *parser) parseGroup() (*node, error) {
	p.pos++ // (
	if p.peek() != '?' {
		p.ncap++
		capIdx := p.ncap
		sub, err := p.parseGroupBody(p.fl)
		if err != nil {
			return nil, err
		}
		return &node{kind: nGroup, cap: capIdx, sub: []*node{sub}}, nil
	}
	p.pos++ // ?
	switch p.peek() {
	case ':':
		p.pos++
		sub, err := p.parseGroupBody(p.fl)
		if err != nil {
			return nil, err
		}
		return &node{kind: nGroup, sub: []*node{sub}}, nil
	case '=', '!':
		neg := p.peek() == '!'
		p.pos++
		p.hasLook = true
		sub, err := p.parseGroupBody(p.fl)
		if err != nil {
			return nil, err
		}
		return &node{kind: nLook, neg: neg, sub: []*node{sub}}, nil
	case '>':
		p.pos++
		sub, err := p.parseGroupBody(p.fl)
		if err != nil {
			return nil, err
		}
		return &node{kind: nAtomic, sub: []*node{sub}}, nil
	case '#':
		for !p.eof() && p.peek() != ')' {
			p.pos++
		}
		if p.eof() {
			return nil, &Error{Code: ErrMismatchedParen}
		}
		p.pos++
		return nil, nil
	case '<':
		p.pos++
		switch p.peek() {
		case '=', '!':
			neg := p.peek() == '!'
			at := p.pos
			p.pos++
			p.hasLook = true
			sub, err := p.parseGroupBody(p.fl)
			if err != nil {
				return nil, err
			}
			return &node{kind: nLook, behind: true, neg: neg, sub: []*node{sub}, pos: at}, nil
		}
		name, err := p.groupName()
		if err != nil {
			return nil, err
		}
		if _, dup := p.names[name]; dup {
			return nil, &Error{Code: ErrBadGroupName}
		}
		p.ncap++
		capIdx := p.ncap
		p.names[name] = capIdx
		sub, err := p.parseGroupBody(p.fl)
		if err != nil {
			return nil, err
		}
		return &node{kind: nGroup, cap: capIdx, sub: []*node{sub}}, nil
	}
	// Flags: (?ismwx-ismwx) or (?ismwx-ismwx:...).
	fl := p.fl
	on := true
	for {
		if p.eof() {
			return nil, p.errAt(p.pos)
		}
		c := p.peek()
		switch c {
		case 'i':
			fl.i = on
		case 'm':
			fl.m = on
		case 's':
			fl.s = on
		case 'w':
			fl.w = on
		case 'x':
			fl.x = on
		case '-':
			if !on {
				return nil, p.errAt(p.pos)
			}
			on = false
		case ')':
			p.pos++
			p.fl = fl
			return nil, nil
		case ':':
			p.pos++
			sub, err := p.parseGroupBody(fl)
			if err != nil {
				return nil, err
			}
			return &node{kind: nGroup, sub: []*node{sub}}, nil
		default:
			return nil, p.errAt(p.pos)
		}
		p.pos++
	}
}

// groupName reads a capture group's name and its closing '>'.
func (p *parser) groupName() (string, error) {
	start := p.pos
	for !p.eof() {
		c := p.peek()
		isLetter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if isLetter || (isDigit && p.pos > start) {
			p.pos++
			continue
		}
		break
	}
	if p.pos == start || p.peek() != '>' {
		return "", p.errAt(p.pos)
	}
	name := string(p.src[start:p.pos])
	p.pos++
	return name, nil
}

// parseGroupBody parses a group's contents with fl in effect and its
// closing parenthesis; the flags in effect before the group come back.
func (p *parser) parseGroupBody(fl flags) (*node, error) {
	outer := p.fl
	p.fl = fl
	sub, err := p.parseAlt()
	if err != nil {
		return nil, err
	}
	if p.peek() != ')' {
		return nil, &Error{Code: ErrMismatchedParen}
	}
	p.pos++
	p.fl = outer
	return sub, nil
}

func hexVal(c rune) int {
	switch {
	case c >= '0' && c <= '9':
		return int(c - '0')
	case c >= 'a' && c <= 'f':
		return int(c-'a') + 10
	case c >= 'A' && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

// readHex reads exactly n hex digits (or, with n == 0, a braced value).
func (p *parser) readHex(n int) (rune, error) {
	if n == 0 {
		p.pos++ // {
		v, digits := 0, 0
		for !p.eof() && hexVal(p.peek()) >= 0 {
			v = v*16 + hexVal(p.peek())
			if v > maxRune {
				return 0, &Error{Code: ErrBadEscape}
			}
			digits++
			p.pos++
		}
		if digits == 0 || digits > 6 || p.peek() != '}' {
			return 0, &Error{Code: ErrBadEscape}
		}
		p.pos++
		return rune(v), nil
	}
	v := 0
	for k := 0; k < n; k++ {
		if p.eof() || hexVal(p.peek()) < 0 {
			return 0, &Error{Code: ErrBadEscape}
		}
		v = v*16 + hexVal(p.peek())
		p.pos++
	}
	if v > maxRune {
		return 0, &Error{Code: ErrBadEscape}
	}
	return rune(v), nil
}

// escapeChar reads the escapes that stand for one character, shared by
// sets; ok is false when the escape is something else.
func (p *parser) escapeChar(c rune) (rune, bool, error) {
	switch c {
	case 'a':
		return 0x07, true, nil
	case 'e':
		return 0x1B, true, nil
	case 'f':
		return '\f', true, nil
	case 'n':
		return '\n', true, nil
	case 'r':
		return '\r', true, nil
	case 't':
		return '\t', true, nil
	case 'c':
		if p.eof() {
			return 0, false, &Error{Code: ErrBadEscape}
		}
		x := p.peek()
		p.pos++
		return x & 0x1F, true, nil
	case 'x':
		if p.peek() == '{' {
			r, err := p.readHex(0)
			return r, true, err
		}
		// \xhh: one or two hex digits.
		if p.eof() || hexVal(p.peek()) < 0 {
			return 0, false, &Error{Code: ErrBadEscape}
		}
		v := hexVal(p.peek())
		p.pos++
		if !p.eof() && hexVal(p.peek()) >= 0 {
			v = v*16 + hexVal(p.peek())
			p.pos++
		}
		return rune(v), true, nil
	case 'u':
		r, err := p.readHex(4)
		return r, true, err
	case 'U':
		r, err := p.readHex(8)
		return r, true, err
	case '0':
		v, digits := 0, 0
		for digits < 3 && !p.eof() && p.peek() >= '0' && p.peek() <= '7' {
			if v*8+int(p.peek()-'0') > 0377 {
				break
			}
			v = v*8 + int(p.peek()-'0')
			digits++
			p.pos++
		}
		if digits == 0 {
			return 0, false, &Error{Code: ErrBadEscape}
		}
		return rune(v), true, nil
	case 'N':
		if p.peek() != '{' {
			return 0, false, &Error{Code: ErrIllegalArgument}
		}
		return 0, false, &Error{Code: ErrUnimplemented}
	}
	return 0, false, nil
}

// escapeSet reads the escapes that stand for a class.
func (p *parser) escapeSet(c rune) (*charSet, bool, error) {
	var base *charSet
	switch c {
	case 'd', 'D':
		base = digitSet
	case 'w', 'W':
		base = wordSet
	case 's', 'S':
		base = spaceSet
	case 'h', 'H':
		base = horizSpaceSet
	case 'v', 'V':
		base = lineTermSet
	case 'p', 'P':
		if p.peek() != '{' {
			return nil, false, &Error{Code: ErrIllegalArgument}
		}
		end := -1
		for k := p.pos + 1; k < len(p.src); k++ {
			if p.src[k] == '}' {
				end = k
				break
			}
		}
		if end < 0 {
			return nil, false, &Error{Code: ErrIllegalArgument}
		}
		name := string(p.src[p.pos+1 : end])
		p.pos = end + 1
		set, ok := propertySet(name)
		if !ok {
			return nil, false, &Error{Code: ErrIllegalArgument}
		}
		base = set
	default:
		return nil, false, nil
	}
	set := p.closed(base)
	if unicode.IsUpper(c) {
		set = set.complement()
	}
	return set, true, nil
}

func (p *parser) parseEscape() (*node, error) {
	p.pos++ // backslash
	if p.eof() {
		return nil, &Error{Code: ErrBadEscape}
	}
	c := p.peek()
	p.pos++
	switch c {
	case 'A':
		return &node{kind: nAssert, assert: aBeginText}, nil
	case 'z':
		return &node{kind: nAssert, assert: aEndText}, nil
	case 'Z':
		return &node{kind: nAssert, assert: aDollar}, nil
	case 'b':
		return &node{kind: nAssert, assert: aWordB}, nil
	case 'B':
		return &node{kind: nAssert, assert: aNotWordB}, nil
	case 'G':
		return &node{kind: nAssert, assert: aPrevMatch}, nil
	case 'X':
		return &node{kind: nGrapheme}, nil
	case 'R':
		return &node{kind: nLineBreak}, nil
	case 'Q':
		var rs []rune
		for !p.eof() {
			if p.peek() == '\\' && p.peekAt(1) == 'E' {
				p.pos += 2
				break
			}
			rs = append(rs, p.peek())
			p.pos++
		}
		if len(rs) == 0 {
			return nil, nil
		}
		return &node{kind: nLit, runes: rs, fold: p.fl.i}, nil
	case 'k':
		if p.peek() != '<' {
			return nil, &Error{Code: ErrBadGroupName}
		}
		p.pos++
		start := p.pos
		for !p.eof() && p.peek() != '>' {
			p.pos++
		}
		if p.eof() || p.pos == start {
			return nil, &Error{Code: ErrBadGroupName}
		}
		name := string(p.src[start:p.pos])
		p.pos++
		ref := &node{kind: nBackref, name: name, fold: p.fl.i}
		p.refs = append(p.refs, ref)
		return ref, nil
	}
	if c >= '1' && c <= '9' {
		// ICU takes digits while the number stays below the groups
		// opened so far.
		n := int(c - '0')
		for n < p.ncap && !p.eof() && p.peek() >= '0' && p.peek() <= '9' {
			next := n*10 + int(p.peek()-'0')
			n = next
			p.pos++
			if n >= p.ncap {
				break
			}
		}
		ref := &node{kind: nBackref, cap: n, fold: p.fl.i}
		p.refs = append(p.refs, ref)
		return ref, nil
	}
	if set, ok, err := p.escapeSet(c); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return &node{kind: nSet, set: set, static: c != 'p' && c != 'P'}, nil
	}
	if r, ok, err := p.escapeChar(c); err != nil || ok {
		if err != nil {
			return nil, err
		}
		return p.lit(r), nil
	}
	// Any other character, letters included, is itself.
	return p.lit(c), nil
}

// parseSet parses a bracket expression starting at '['.
func (p *parser) parseSet() (*charSet, bool, error) {
	p.pos++ // [
	// [:name:] and [:^name:] are sets of their own.
	if p.peek() == ':' {
		if set, ok, err := p.posixSet(); err != nil || ok {
			return set, false, err
		}
	}
	neg := false
	if p.peek() == '^' {
		neg = true
		p.pos++
	}
	set, err := p.setBody(true)
	if err != nil {
		return nil, false, err
	}
	return set, neg, nil
}

// posixSet reads ":name:]" (p.pos at ':'), reporting ok=false when the
// text is no such class.
func (p *parser) posixSet() (*charSet, bool, error) {
	end := -1
	for k := p.pos + 1; k+1 < len(p.src); k++ {
		if p.src[k] == ':' && p.src[k+1] == ']' {
			end = k
			break
		}
		if p.src[k] == ']' || p.src[k] == '[' {
			break
		}
	}
	if end < 0 {
		return nil, false, nil
	}
	name := string(p.src[p.pos+1 : end])
	neg := strings.HasPrefix(name, "^")
	name = strings.TrimPrefix(name, "^")
	set, ok := propertySet(name)
	if !ok {
		return nil, false, &Error{Code: ErrIllegalArgument}
	}
	p.pos = end + 2
	set = p.closed(set)
	if neg {
		set = set.complement()
	}
	return set, true, nil
}

// setBody parses a set's items up to and including its ']'.
func (p *parser) setBody(first bool) (*charSet, error) {
	acc := &charSet{}
	op := 0 // pending operator: '&' or '-'
	var right *charSet
	apply := func() {
		switch op {
		case '&':
			acc = acc.intersect(right)
		case '-':
			acc = acc.minus(right)
		}
		op, right = 0, nil
	}
	cur := func() *charSet {
		if op != 0 {
			if right == nil {
				right = &charSet{}
			}
			return right
		}
		return acc
	}
	prevChar := rune(-1) // the last single character, for ranges
	lastWasSet := false
	for {
		p.skipSpace()
		if p.eof() {
			return nil, &Error{Code: ErrMissingBracket}
		}
		c := p.peek()
		switch {
		case c == ']' && !first:
			if op != 0 && right == nil {
				return nil, p.errAt(p.pos)
			}
			p.pos++
			apply()
			return acc.normalize(), nil
		case c == '[':
			p.pos++
			var sub *charSet
			if p.peek() == ':' {
				s, ok, err := p.posixSet()
				if err != nil {
					return nil, err
				}
				if ok {
					sub = s
				}
			}
			if sub == nil {
				neg := false
				if p.peek() == '^' {
					neg = true
					p.pos++
				}
				s, err := p.setBody(true)
				if err != nil {
					return nil, err
				}
				if neg {
					s = s.complement()
				}
				sub = s
			}
			cur().addSet(sub)
			prevChar, lastWasSet = -1, true
			first = false
			continue
		case (c == '&' && p.peekAt(1) == '&') || (c == '-' && p.peekAt(1) == '-'):
			if first || (acc.r == nil && op == 0 && !lastWasSet && prevChar < 0) {
				return nil, p.errAt(p.pos + 1)
			}
			apply()
			op = int(c)
			p.pos += 2
			p.skipSpace()
			if p.peek() == ']' {
				return nil, p.errAt(p.pos)
			}
			prevChar, lastWasSet = -1, false
			continue
		case (c == '&' || c == '-') && lastWasSet && p.peekAt(1) == '[':
			// [[a-z]-[b]] and [[a-z]&[b]]: operators between sets.
			apply()
			op = int(c)
			p.pos++
			prevChar, lastWasSet = -1, false
			continue
		case c == '-' && prevChar >= 0 && p.peekAt(1) != ']' && p.peekAt(1) >= 0:
			// A range prevChar-x.
			p.pos++
			p.skipSpace()
			at := p.pos
			if p.peek() == '\\' {
				at++
			}
			hi, isChar, err := p.setChar()
			if err != nil {
				return nil, err
			}
			if !isChar {
				return nil, p.errAt(at)
			}
			if hi < prevChar {
				return nil, &Error{Code: ErrInvalidRange}
			}
			cur().addSet(p.closed(&charSet{r: []rng{{prevChar, hi}}}))
			prevChar, lastWasSet = -1, false
			first = false
			continue
		}
		first = false
		if c == '\\' {
			p.pos++
			if p.eof() {
				return nil, &Error{Code: ErrBadEscape}
			}
			e := p.peek()
			p.pos++
			if set, ok, err := p.escapeSet(e); err != nil || ok {
				if err != nil {
					return nil, err
				}
				cur().addSet(set)
				prevChar, lastWasSet = -1, true
				continue
			}
			if e == 'Q' {
				for !p.eof() {
					if p.peek() == '\\' && p.peekAt(1) == 'E' {
						p.pos += 2
						break
					}
					cur().addSet(p.closed(runesSet(p.peek())))
					p.pos++
				}
				prevChar, lastWasSet = -1, false
				continue
			}
			r, ok, err := p.escapeChar(e)
			if err != nil {
				return nil, err
			}
			if !ok {
				r = e
			}
			cur().addSet(p.closed(runesSet(r)))
			prevChar, lastWasSet = r, false
			continue
		}
		p.pos++
		cur().addSet(p.closed(runesSet(c)))
		prevChar, lastWasSet = c, false
	}
}

// setChar reads one character of a set (a range's upper end); isChar is
// false for a class escape.
func (p *parser) setChar() (rune, bool, error) {
	if p.eof() {
		return 0, false, &Error{Code: ErrMissingBracket}
	}
	c := p.peek()
	switch c {
	case '[', ']':
		return 0, false, nil
	case '\\':
		p.pos++
		if p.eof() {
			return 0, false, &Error{Code: ErrBadEscape}
		}
		e := p.peek()
		p.pos++
		switch e {
		case 'd', 'D', 'w', 'W', 's', 'S', 'h', 'H', 'v', 'V', 'p', 'P':
			return 0, false, nil
		}
		r, ok, err := p.escapeChar(e)
		if err != nil {
			return 0, false, err
		}
		if !ok {
			r = e
		}
		return r, true, nil
	}
	p.pos++
	return c, true, nil
}
