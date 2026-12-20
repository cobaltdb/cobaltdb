package icuregex

import "unicode"

type opcode uint8

const (
	opMatch      opcode = iota // success (of the program or a nested one)
	opChar                     // r
	opCharFold                 // r, compared by simple case folding
	opString                   // runes
	opStringFold               // runes: the pattern's full case folding
	opSet                      // set, neg, fold
	opAny                      // any; dotAll
	opAssert                   // assert
	opSave                     // slot x = pos
	opSplit                    // try x, then y
	opJmp                      // x
	opBackref                  // group x; fold
	opRepeatOne                // matcher x repeated min..max; greedy, possessive
	opSetPos                   // slot x = pos
	opLoopCheck                // after a star body: no progress since slot y -> x (exit); else z
	opPlusCheck                // after a plus body: no progress since slot y -> x (exit); else next
	// With possessive set, a loop check without progress is ICU's endless
	// loop: the search runs out of time (or, without a time limit, exits).
	opCountInit // slot x = 0
	opCountTest // counter x, min, max, greedy: body is next, exit y
	opCountNext // counter x, progress slot y, min: back to z (test) or exit w
	opSub       // nested program at x, then y; sub kind
	opGrapheme  // \X
	opLineBreak // \R
)

// subKind is the kind of a nested program.
type subKind uint8

const (
	subAtomic subKind = iota
	subAhead
	subNotAhead
	subBehind
	subNotBehind
)

type inst struct {
	op         opcode
	x, y, z, w int
	r          rune
	runes      []rune
	set        *charSet
	neg        bool
	fold       bool
	dotAll     bool
	unix       bool
	greedy     bool
	possessive bool
	icuLoop    bool // ICU runs this single-character loop as one step (LOOP_SR_I, LOOP_DOT_I)
	assert     assertKind
	min, max   int
	sub        subKind
}

type compiler struct {
	prog     []inst
	matchers []inst
	nslots   int
	// frameExtra counts the per-state data ICU keeps for loops, which
	// sizes its stack frames.
	frameExtra int
}

func (c *compiler) emit(i inst) int {
	c.prog = append(c.prog, i)
	return len(c.prog) - 1
}

func (c *compiler) slot() int {
	c.nslots++
	return c.nslots - 1
}

// canonFold is a code point's simple case folding class, represented by
// its smallest member.
func canonFold(r rune) rune {
	m := r
	for f := unicode.SimpleFold(r); f != r; f = unicode.SimpleFold(f) {
		if f < m {
			m = f
		}
	}
	return m
}

// appendFullFold appends r's full case folding, each character as its
// simple folding class.
func appendFullFold(dst []rune, r rune) []rune {
	if s, ok := fullFolds[r]; ok {
		for _, f := range s {
			dst = append(dst, canonFold(f))
		}
		return dst
	}
	return append(dst, canonFold(r))
}

func fullFold(rs []rune) []rune {
	out := make([]rune, 0, len(rs))
	for _, r := range rs {
		out = appendFullFold(out, r)
	}
	return out
}

// lengths returns the shortest and longest text n matches, in code
// points; max is -1 when unbounded.
func lengths(n *node) (int, int) {
	switch n.kind {
	case nEmpty, nAssert, nLook:
		return 0, 0
	case nLit:
		if n.fold {
			// A folded character may stand for up to three.
			f := len(fullFold(n.runes))
			return (f + 2) / 3, f
		}
		return len(n.runes), len(n.runes)
	case nSet:
		return 1, 1
	case nAny:
		if n.dotAll {
			return 1, 2
		}
		return 1, 1
	case nLineBreak:
		return 1, 2
	case nGroup, nAtomic:
		return lengths(n.sub[0])
	case nConcat:
		lo, hi := 0, 0
		for _, s := range n.sub {
			a, b := lengths(s)
			lo += a
			if hi >= 0 {
				if b < 0 {
					hi = -1
				} else {
					hi += b
				}
			}
		}
		return lo, hi
	case nAlt:
		lo, hi := -1, 0
		for _, s := range n.sub {
			a, b := lengths(s)
			if lo < 0 || a < lo {
				lo = a
			}
			if hi >= 0 && (b < 0 || b > hi) {
				hi = b
			}
		}
		return lo, hi
	case nRepeat:
		a, b := lengths(n.sub[0])
		lo := a * n.min
		switch {
		case b == 0:
			return lo, 0
		case b < 0 || n.max < 0:
			return lo, -1
		}
		return lo, b * n.max
	}
	return 0, -1 // back-references and \X
}

// singleChar reports whether n always matches exactly one code point,
// returning the matcher instruction for it.
func singleChar(n *node) (inst, bool) {
	switch n.kind {
	case nLit:
		if len(n.runes) != 1 {
			return inst{}, false
		}
		if n.fold {
			if _, multi := fullFolds[n.runes[0]]; multi {
				return inst{}, false
			}
			return inst{op: opCharFold, r: canonFold(n.runes[0])}, true
		}
		return inst{op: opChar, r: n.runes[0]}, true
	case nSet:
		return inst{op: opSet, set: n.set, neg: n.neg, fold: n.fold}, true
	case nAny:
		return inst{op: opAny, dotAll: n.dotAll, unix: n.unix}, true
	case nGroup:
		if n.cap == 0 {
			return singleChar(n.sub[0])
		}
	}
	return inst{}, false
}

func (c *compiler) compile(n *node) error {
	switch n.kind {
	case nEmpty:
	case nLit:
		switch {
		case n.fold:
			c.emit(inst{op: opStringFold, runes: fullFold(n.runes)})
		case len(n.runes) == 1:
			c.emit(inst{op: opChar, r: n.runes[0]})
		default:
			c.emit(inst{op: opString, runes: n.runes})
		}
	case nSet:
		c.emit(inst{op: opSet, set: n.set, neg: n.neg, fold: n.fold})
	case nAny:
		c.emit(inst{op: opAny, dotAll: n.dotAll, unix: n.unix})
	case nAssert:
		c.emit(inst{op: opAssert, assert: n.assert})
	case nGrapheme:
		c.emit(inst{op: opGrapheme})
	case nLineBreak:
		c.emit(inst{op: opLineBreak})
	case nBackref:
		c.emit(inst{op: opBackref, x: n.cap, fold: n.fold})
	case nGroup:
		if n.cap > 0 {
			c.emit(inst{op: opSave, x: 2 * n.cap})
		}
		if err := c.compile(n.sub[0]); err != nil {
			return err
		}
		if n.cap > 0 {
			c.emit(inst{op: opSave, x: 2*n.cap + 1})
		}
	case nConcat:
		for _, s := range n.sub {
			if err := c.compile(s); err != nil {
				return err
			}
		}
	case nAlt:
		var jumps []int
		for k, s := range n.sub {
			if k < len(n.sub)-1 {
				split := c.emit(inst{op: opSplit})
				c.prog[split].x = split + 1
				if err := c.compile(s); err != nil {
					return err
				}
				jumps = append(jumps, c.emit(inst{op: opJmp}))
				c.prog[split].y = len(c.prog)
				continue
			}
			if err := c.compile(s); err != nil {
				return err
			}
		}
		for _, j := range jumps {
			c.prog[j].x = len(c.prog)
		}
	case nAtomic:
		return c.compileSub(subAtomic, n.sub[0], 0, 0)
	case nLook:
		kind := subAhead
		lo, hi := 0, 0
		if n.behind {
			kind = subBehind
			lo, hi = lengths(n.sub[0])
			if hi < 0 {
				return &Error{Code: ErrLookBehindLimit}
			}
		}
		if n.neg {
			kind++
		}
		return c.compileSub(kind, n.sub[0], lo, hi)
	case nRepeat:
		return c.compileRepeat(n)
	}
	return nil
}

// compileSub lays out a nested program: opSub, the body, opMatch.
func (c *compiler) compileSub(kind subKind, body *node, lo, hi int) error {
	at := c.emit(inst{op: opSub, sub: kind, min: lo, max: hi})
	c.prog[at].x = at + 1
	if err := c.compile(body); err != nil {
		return err
	}
	c.emit(inst{op: opMatch})
	c.prog[at].y = len(c.prog)
	return nil
}

func (c *compiler) compileRepeat(n *node) error {
	c.frameExtra += icuLoopData(n)
	child := n.sub[0]
	if n.possessive {
		inner := *n
		inner.possessive = false
		inner.greedy = true
		inner.spin = n.max < 0 && n.min <= 1 && !n.braces
		if m, ok := singleChar(child); ok {
			c.matchers = append(c.matchers, m)
			c.emit(inst{op: opRepeatOne, x: len(c.matchers) - 1, min: n.min, max: n.max, greedy: true, possessive: true})
			return nil
		}
		return c.compileSub(subAtomic, &inner, 0, 0)
	}
	if n.max == 0 {
		return nil
	}
	if m, ok := singleChar(child); ok {
		c.matchers = append(c.matchers, m)
		c.emit(inst{op: opRepeatOne, x: len(c.matchers) - 1, min: n.min, max: n.max, greedy: n.greedy, icuLoop: icuLoop(n, child)})
		return nil
	}
	if n.min == 1 && n.max == 1 {
		return c.compile(child)
	}
	lo, _ := lengths(child)
	canEmpty := lo == 0
	switch {
	case n.min == 0 && n.max == 1:
		split := c.emit(inst{op: opSplit})
		body := len(c.prog)
		if err := c.compile(child); err != nil {
			return err
		}
		c.setSplit(split, body, len(c.prog), n.greedy)
	case n.max < 0 && n.min == 0:
		loop := c.emit(inst{op: opSplit})
		body := len(c.prog)
		ps := -1
		if canEmpty {
			ps = c.slot()
			c.emit(inst{op: opSetPos, x: ps})
		}
		if err := c.compile(child); err != nil {
			return err
		}
		if canEmpty {
			check := c.emit(inst{op: opLoopCheck, y: ps, z: loop, possessive: spins(n), greedy: n.greedy})
			c.prog[check].x = check + 1
		} else {
			c.emit(inst{op: opJmp, x: loop})
		}
		c.setSplit(loop, body, len(c.prog), n.greedy)
	case n.max < 0 && n.min == 1:
		body := len(c.prog)
		ps := -1
		if canEmpty {
			ps = c.slot()
			c.emit(inst{op: opSetPos, x: ps})
		}
		if err := c.compile(child); err != nil {
			return err
		}
		var check int
		if canEmpty {
			check = c.emit(inst{op: opPlusCheck, y: ps, possessive: spins(n), greedy: n.greedy})
		}
		split := c.emit(inst{op: opSplit})
		c.setSplit(split, body, split+1, n.greedy)
		if canEmpty {
			c.prog[check].x = split + 1
		}
	default:
		ctr, ps := c.slot(), c.slot()
		c.emit(inst{op: opCountInit, x: ctr})
		test := c.emit(inst{op: opCountTest, x: ctr, min: n.min, max: n.max, greedy: n.greedy})
		c.emit(inst{op: opSetPos, x: ps})
		if err := c.compile(child); err != nil {
			return err
		}
		next := c.emit(inst{op: opCountNext, x: ctr, y: ps, z: test, min: n.min})
		c.prog[next].w = len(c.prog)
		c.prog[test].y = len(c.prog)
	}
	return nil
}

// spins reports whether ICU runs the star or plus n forever once an
// iteration matched empty and the loop must go on: a possessive one, or
// a lazy one (not an interval). MySQL then stops at its time limit.
func spins(n *node) bool {
	return n.spin || !n.greedy && !n.braces
}

// icuSingleOp reports whether ICU compiles n to one operation.
func icuSingleOp(n *node) bool {
	return n.kind == nSet || n.kind == nAny || n.kind == nLit && len(n.runes) == 1 || n.kind == nLineBreak
}

// counted reports whether ICU compiles the interval n to a counted loop
// rather than writing its body out min..max times (up to ten copies of
// one operation).
func counted(n *node) bool {
	return n.braces && !(n.max >= 0 && n.max <= 10 && (icuSingleOp(n.sub[0]) || n.max == 1))
}

// icuMinLen is ICU's minMatchLength, which a match start must leave room
// for: a case-insensitive literal counts one, and a counted loop's body
// once, whatever its minimum.
func icuMinLen(n *node) int {
	switch n.kind {
	case nLit:
		if n.fold {
			return 1
		}
		return len(n.runes)
	case nSet, nAny, nLineBreak, nGrapheme:
		return 1
	case nGroup, nAtomic:
		return icuMinLen(n.sub[0])
	case nConcat:
		total := 0
		for _, s := range n.sub {
			total += icuMinLen(s)
		}
		return total
	case nAlt:
		lo := -1
		for _, s := range n.sub {
			if a := icuMinLen(s); lo < 0 || a < lo {
				lo = a
			}
		}
		return lo
	case nRepeat:
		if n.min == 0 {
			return 0
		}
		body := icuMinLen(n.sub[0])
		if counted(n) || !n.braces {
			return body
		}
		return body * n.min
	}
	return 0
}

// icuLoopData is the number of frame slots ICU gives the loop n: one
// for a loop over a set or dot it runs as one step, one for a star or
// plus whose body may match empty, and for an interval it does not
// write out inline, a counter and, when unbounded, a progress check.
func icuLoopData(n *node) int {
	child := n.sub[0]
	single := icuSingleOp(child)
	if counted(n) {
		if n.max < 0 {
			return 2
		}
		return 1
	}
	if n.max >= 0 && !n.braces {
		return 0
	}
	if n.braces {
		return 0
	}
	if icuLoop(n, child) && !n.possessive {
		return 1
	}
	if min, _ := lengths(child); min == 0 && !single && !n.possessive && !n.spin {
		// A possessive loop keeps no position: it never checks for an
		// empty turn.
		return 1
	}
	return 0
}

// icuLoop reports whether ICU compiles the greedy star or plus n into
// one of its single-step loops: over a set it built (not a class escape,
// not a one-character set, which it makes a character) or a dot.
func icuLoop(n, child *node) bool {
	if !n.greedy || n.max >= 0 || n.min > 1 {
		return false
	}
	// A group, even (?:[ab]), is a block to ICU: its loop saves a state
	// per turn.
	switch child.kind {
	case nAny:
		return true
	case nSet:
		if child.static {
			return false
		}
		r := child.set.r
		return child.neg || len(r) != 1 || r[0].lo != r[0].hi
	}
	return false
}

// setSplit points a split at body and exit in the quantifier's order.
func (c *compiler) setSplit(at, body, exit int, greedy bool) {
	if greedy {
		c.prog[at].x, c.prog[at].y = body, exit
	} else {
		c.prog[at].x, c.prog[at].y = exit, body
	}
}
