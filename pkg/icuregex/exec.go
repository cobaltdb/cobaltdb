package icuregex

import "slices"

import "unicode"

// Frame kinds on the backtrack stack.
const (
	frAlt     = iota // resume at pc
	frBackoff        // a greedy single-character loop gives one back (aux: the shortest end)
	frExtend         // a lazy single-character loop takes one more (aux: its count)
	frSpin           // a lazy loop's next turn after an empty one: ICU's endless loop
)

// frameHead is the number of ints before a frame's slots: pc, pos, kind,
// aux, and the number of ICU stack frames the frame stands for.
const frameHead = 5

// ticksPerUnit is the number of backtrack points ICU counts as one unit
// of regexp_time_limit.
const ticksPerUnit = 10000

type machine struct {
	re       *Regexp
	t        *text
	text     text // t's storage, kept with the machine for reuse
	in       []rune
	slots    []int
	stack    []int
	ticks    int
	maxTicks int
	// frames counts the stack frames ICU would hold, each of icuFrame
	// bytes, against maxStack bytes.
	frames   int
	icuFrame int
	maxStack int
	gpos     int           // where \G matches
	marks    []int         // the ticks counted when each loop's turn began
	fmarks   []int         // the frames held then
	snaps    map[int][]int // the slots at a loop's last empty turn
	err      error
}

// maxPooledRunes bounds the subject a pooled machine keeps room for.
const maxPooledRunes = 1 << 16

// getMachine returns a machine for searching s, reused from re's pool
// when it can be: a WHERE clause runs one search per row.
func (re *Regexp) getMachine(s string, lim Limits) *machine {
	m, _ := re.pool.Get().(*machine)
	if m == nil {
		m = &machine{re: re, marks: make([]int, re.nslots), fmarks: make([]int, re.nslots), slots: make([]int, re.nslots)}
	}
	m.text.reset(s)
	m.t, m.in = &m.text, m.text.in
	m.stack = m.stack[:0]
	m.ticks, m.frames, m.gpos, m.err, m.snaps = 0, 0, 0, nil, nil
	m.maxTicks, m.maxStack, m.icuFrame = 0, 0, 0
	if lim.TimeLimit > 0 {
		m.maxTicks = lim.TimeLimit * ticksPerUnit
	}
	if lim.StackLimit > 0 {
		// ICU reads the limit as a count of four-byte units (its
		// setStackLimit divides by sizeof(int32_t)) but holds int64s; a
		// frame is the input and pattern index, three slots per group
		// and the loops' data.
		m.icuFrame = re.frame
		m.maxStack = lim.StackLimit / 4
		if m.maxStack < m.icuFrame {
			m.maxStack = m.icuFrame
		}
		// ICU's stack also holds the current state and the one the
		// search started from.
		m.maxStack -= 2 * m.icuFrame
	}
	return m
}

// putMachine gives m back to the pool unless it holds a large subject
// or stack.
func (re *Regexp) putMachine(m *machine) {
	if cap(m.text.in) > maxPooledRunes || cap(m.stack) > 4*maxPooledRunes {
		return
	}
	m.text.s, m.t = "", nil
	re.pool.Put(m)
}

// tick counts n of ICU's time units; false when the time ran out.
func (m *machine) tick(n int) bool {
	if m.maxTicks > 0 {
		m.ticks += n
		if m.ticks >= m.maxTicks {
			m.err = &Error{Code: ErrTimeOut}
			return false
		}
	}
	return true
}

// find searches from code point pos; it returns the slots of the first
// match, or nil.
func (m *machine) find(pos, gpos int) ([]int, error) {
	m.gpos = gpos
	slots := m.slots
	n := len(m.in)
	// As ICU, no match can start past the end less the shortest match,
	// nor (when every match takes text) at a character none starts with.
	m.snaps = nil
	for start := pos; start <= n-m.re.minLen; start++ {
		switch {
		case m.re.anchor == anchorStart:
			if start > 0 {
				return nil, nil
			}
		case m.re.anchor == anchorLine:
			// ICU tries only line starts, whatever they hold.
			for start < n && !m.assert(m.re.lineStart, start) {
				start++
			}
			if start > n-m.re.minLen || !m.assert(m.re.lineStart, start) {
				return nil, nil
			}
		case m.re.startSet != nil:
			set := m.re.startSet
			for start < n && !set.contains(m.in[start]) {
				start++
			}
			if start > n-m.re.minLen {
				return nil, nil
			}
		}
		for k := range slots {
			slots[k] = -1
		}
		// ICU counts a unit for each start it tries, over every find of
		// a REGEXP_REPLACE or REGEXP_INSTR.
		if !m.tick(1) {
			return nil, m.err
		}
		_, ok := m.run(0, start, slots, -1)
		if m.err != nil {
			return nil, m.err
		}
		if ok {
			return slots, nil
		}
	}
	return nil, nil
}

func isLineTerm(c rune) bool {
	return c == '\n' || c == 0x0B || c == '\f' || c == '\r' || c == 0x85 || c == 0x2028 || c == 0x2029
}

// push saves a backtrack point standing for weight ICU frames, counting
// ticks time units.
func (m *machine) push(pc, pos, kind, aux, weight int, slots []int, ticks int) bool {
	if ticks > 0 && !m.tick(ticks) {
		return false
	}
	if m.maxStack > 0 && (m.frames+weight)*m.icuFrame > m.maxStack {
		m.err = &Error{Code: ErrStackOverflow}
		return false
	}
	m.frames += weight
	m.stack = append(m.stack, pc, pos, kind, aux, weight)
	m.stack = append(m.stack, slots...)
	return true
}

// emptyTurn handles a loop iteration that matched empty. ICU checks no
// progress in a possessive or lazy loop: it goes round a possessive one
// again at once, and a lazy one when what follows fails, which runs
// forever (spin) once a turn leaves the state as the last one did (a
// back-reference may match otherwise the next time). again reports that
// the loop goes on at next.
func (m *machine) emptyTurn(ip *inst, pos int, slots []int, next int) (again, ok bool) {
	if !ip.possessive {
		return false, true
	}
	if !ip.greedy {
		return false, m.push(next, pos, frSpin, ip.y, 0, slots, 0)
	}
	if m.sameTurn(ip.y, slots) {
		// Each turn saves one state and repeats what the empty turn did.
		return false, !m.spin(m.ticks-m.marks[ip.y]+1, m.frames-m.fmarks[ip.y]+1)
	}
	return true, true
}

// sameTurn reports whether slots repeat the last empty turn of the loop
// whose position is in slot y, and keeps them otherwise.
func (m *machine) sameTurn(y int, slots []int) bool {
	if prev, ok := m.snaps[y]; ok && slices.Equal(prev, slots) {
		return true
	}
	if m.snaps == nil {
		m.snaps = map[int][]int{}
	}
	m.snaps[y] = slices.Clone(slots)
	return false
}

// spin stands for ICU looping on an empty iteration of a possessive
// star or plus until the time limit stops it; it reports whether the
// search failed so.
func (m *machine) spin(ticks, frames int) bool {
	if m.maxTicks == 0 && m.maxStack == 0 {
		return false
	}
	// Each turn keeps its states: the stack or the time runs out first.
	if m.maxStack > 0 && (m.maxTicks == 0 || (m.maxStack/m.icuFrame-m.frames)/frames < (m.maxTicks-m.ticks)/ticks) {
		m.err = &Error{Code: ErrStackOverflow}
	} else {
		m.err = &Error{Code: ErrTimeOut}
	}
	return true
}

// matchOne reports how many code points matcher mi takes at pos (0: no
// match).
func (m *machine) matchOne(mi *inst, pos int) int {
	in := m.in
	if pos >= len(in) {
		return 0
	}
	c := in[pos]
	switch mi.op {
	case opChar:
		if c == mi.r {
			return 1
		}
	case opCharFold:
		if canonFold(c) == mi.r {
			return 1
		}
	case opSet:
		var in bool
		if mi.fold {
			in = mi.set.containsFold(c)
		} else {
			in = mi.set.contains(c)
		}
		if in != mi.neg {
			return 1
		}
	case opAny:
		if mi.dotAll {
			if c == '\r' && pos+1 < len(in) && in[pos+1] == '\n' {
				return 2
			}
			return 1
		}
		if mi.unix && c != '\n' || !mi.unix && !isLineTerm(c) {
			return 1
		}
	}
	return 0
}

// matchFolded matches want, a full case folding, against the text at
// pos, character by character; it returns the end or -1.
func (m *machine) matchFolded(want []rune, pos int) int {
	var buf [4]rune
	j := 0
	for j < len(want) {
		if pos >= len(m.in) {
			return -1
		}
		f := appendFullFold(buf[:0], m.in[pos])
		if j+len(f) > len(want) {
			return -1
		}
		for k, r := range f {
			if want[j+k] != r {
				return -1
			}
		}
		j += len(f)
		pos++
	}
	return pos
}

func (m *machine) isWord(c rune) bool { return wordSet.contains(c) }

func skippedByBoundary(c rune) bool {
	return graphemeExtendSet.contains(c) || formatSet.contains(c)
}

// wordBoundary is ICU's isWordBoundary.
func (m *machine) wordBoundary(pos int) bool {
	in := m.in
	cIsWord := false
	if pos < len(in) {
		c := in[pos]
		if skippedByBoundary(c) {
			return false
		}
		cIsWord = m.isWord(c)
	}
	prevIsWord := false
	for k := pos - 1; k >= 0; k-- {
		if !skippedByBoundary(in[k]) {
			prevIsWord = m.isWord(in[k])
			break
		}
	}
	return cIsWord != prevIsWord
}

func (m *machine) assert(kind assertKind, pos int) bool {
	in := m.in
	n := len(in)
	switch kind {
	case aCaret, aBeginText:
		return pos == 0
	case aCaretM:
		if pos == 0 {
			return true
		}
		if pos >= n {
			return false
		}
		c := in[pos-1]
		return isLineTerm(c) && !(c == '\r' && in[pos] == '\n')
	case aDollar:
		if pos >= n {
			return true
		}
		c := in[pos]
		if pos+1 == n {
			if isLineTerm(c) && !(c == '\n' && pos > 0 && in[pos-1] == '\r') {
				return true
			}
			return false
		}
		return c == '\r' && in[pos+1] == '\n' && pos+2 == n
	case aDollarM:
		if pos >= n {
			return true
		}
		c := in[pos]
		return isLineTerm(c) && !(c == '\n' && pos > 0 && in[pos-1] == '\r')
	case aCaretMD:
		return pos == 0 || pos < n && in[pos-1] == '\n'
	case aDollarD:
		return pos >= n || pos+1 == n && in[pos] == '\n'
	case aDollarMD:
		return pos >= n || in[pos] == '\n'
	case aEndText:
		return pos >= n
	case aWordB:
		return m.wordBoundary(pos)
	case aNotWordB:
		return !m.wordBoundary(pos)
	case aPrevMatch:
		return pos == m.gpos
	}
	return false
}

// run executes the program from pc at pos. A nested run (target >= 0
// for look-behind) must end at target. It returns the end position.
func (m *machine) run(pc, pos int, slots []int, target int) (int, bool) {
	prog := m.re.prog
	in := m.in
	n := len(in)
	base := len(m.stack)
	baseFrames := m.frames
	ns := len(slots)
	defer func() { m.frames = baseFrames }()
	for {
		ip := &prog[pc]
		switch ip.op {
		case opMatch:
			if target >= 0 && pos != target {
				goto fail
			}
			m.stack = m.stack[:base]
			return pos, true
		case opChar:
			if pos < n && in[pos] == ip.r {
				pos++
				pc++
				continue
			}
			goto fail
		case opCharFold, opSet, opAny:
			if k := m.matchOne(ip, pos); k > 0 {
				pos += k
				pc++
				continue
			}
			goto fail
		case opString:
			if pos+len(ip.runes) > n {
				goto fail
			}
			for k, r := range ip.runes {
				if in[pos+k] != r {
					goto fail
				}
			}
			pos += len(ip.runes)
			pc++
			continue
		case opStringFold:
			end := m.matchFolded(ip.runes, pos)
			if end < 0 {
				goto fail
			}
			pos = end
			pc++
			continue
		case opAssert:
			if !m.assert(ip.assert, pos) {
				goto fail
			}
			pc++
			continue
		case opSave:
			slots[ip.x] = pos
			pc++
			continue
		case opSetPos:
			slots[ip.x] = pos
			m.marks[ip.x] = m.ticks
			m.fmarks[ip.x] = m.frames
			pc++
			continue
		case opJmp:
			pc = ip.x
			continue
		case opSplit:
			if !m.push(ip.y, pos, frAlt, 0, 1, slots, 1) {
				return 0, false
			}
			pc = ip.x
			continue
		case opBackref:
			s, e := slots[2*ip.x], slots[2*ip.x+1]
			if s < 0 || e < 0 {
				goto fail
			}
			if ip.fold {
				end := m.matchFolded(fullFold(in[s:e]), pos)
				if end < 0 {
					goto fail
				}
				pos = end
			} else {
				if pos+(e-s) > n {
					goto fail
				}
				for k := 0; k < e-s; k++ {
					if in[pos+k] != in[s+k] {
						goto fail
					}
				}
				pos += e - s
			}
			pc++
			continue
		case opRepeatOne:
			mi := &m.re.matchers[ip.x]
			start := pos
			count := 0
			if ip.greedy {
				var minEnd int
				for ip.max < 0 || count < ip.max {
					k := m.matchOne(mi, pos)
					if k == 0 {
						break
					}
					pos += k
					count++
					if count == ip.min {
						minEnd = pos
					}
				}
				if count < ip.min {
					goto fail
				}
				if ip.min == 0 {
					minEnd = start
				}
				switch {
				case ip.icuLoop:
					if pos > minEnd && !m.push(pc, pos, frBackoff, minEnd, 1, slots, 1) {
						return 0, false
					}
				case ip.possessive || pos == minEnd:
					// ICU saves a state before each optional turn, and
					// keeps a possessive loop's until the loop ends.
					if !m.tick(count - ip.min + 1) {
						return 0, false
					}
					if ip.possessive && m.maxStack > 0 && (m.frames+count-ip.min+1)*m.icuFrame > m.maxStack {
						m.err = &Error{Code: ErrStackOverflow}
						return 0, false
					}
				default:
					if !m.push(pc, pos, frBackoff, minEnd, count-ip.min, slots, count-ip.min+1) {
						return 0, false
					}
				}
				pc++
				continue
			}
			for count < ip.min {
				k := m.matchOne(mi, pos)
				if k == 0 {
					goto fail
				}
				pos += k
				count++
			}
			if ip.max < 0 || count < ip.max {
				if !m.push(pc, pos, frExtend, count, 1, slots, 1) {
					return 0, false
				}
			}
			pc++
			continue
		case opLoopCheck:
			if pos == slots[ip.y] {
				again, ok := m.emptyTurn(ip, pos, slots, ip.z)
				if !ok {
					return 0, false
				}
				if !again {
					pc = ip.x
					continue
				}
			}
			pc = ip.z
			continue
		case opPlusCheck:
			if pos == slots[ip.y] {
				again, ok := m.emptyTurn(ip, pos, slots, pc+1)
				if !ok {
					return 0, false
				}
				if !again {
					pc = ip.x
					continue
				}
			}
			pc++
			continue
		case opCountInit:
			slots[ip.x] = 0
			pc++
			continue
		case opCountTest:
			c := slots[ip.x]
			switch {
			case c < ip.min:
				pc++
			case ip.max < 0 || c < ip.max:
				if ip.greedy {
					if !m.push(ip.y, pos, frAlt, 0, 1, slots, 1) {
						return 0, false
					}
					pc++
				} else {
					if !m.push(pc+1, pos, frAlt, 0, 1, slots, 1) {
						return 0, false
					}
					pc = ip.y
				}
			default:
				pc = ip.y
			}
			continue
		case opCountNext:
			slots[ip.x]++
			if pos == slots[ip.y] && slots[ip.x] >= ip.min {
				pc = ip.w
			} else {
				pc = ip.z
			}
			continue
		case opSub:
			ok := m.runSub(ip, &pos, slots)
			if m.err != nil {
				return 0, false
			}
			if !ok {
				goto fail
			}
			pc = ip.y
			continue
		case opGrapheme:
			if pos >= n {
				goto fail
			}
			if in[pos] == '\r' && pos+1 < n && in[pos+1] == '\n' {
				pos += 2
			} else {
				pos++
				for pos < n && (graphemeExtendSet.contains(in[pos]) || in[pos] == 0x200D || unicode.Is(unicode.Mc, in[pos])) {
					pos++
				}
			}
			pc++
			continue
		case opLineBreak:
			if pos >= n {
				goto fail
			}
			if in[pos] == '\r' && pos+1 < n && in[pos+1] == '\n' {
				pos += 2
			} else if isLineTerm(in[pos]) {
				pos++
			} else {
				goto fail
			}
			pc++
			continue
		}
	fail:
		for {
			if len(m.stack) <= base {
				m.stack = m.stack[:base]
				return 0, false
			}
			top := len(m.stack) - frameHead - ns
			f := m.stack[top:]
			fpc, fpos, kind, aux, weight := f[0], f[1], f[2], f[3], f[4]
			copy(slots, f[frameHead:])
			m.stack = m.stack[:top]
			m.frames -= weight
			switch kind {
			case frAlt:
				pc, pos = fpc, fpos
			case frSpin:
				// What follows a lazy loop's empty turn failed: ICU turns
				// again. A turn like the last runs forever, saving a
				// state and dropping it again: only the time runs out.
				if m.sameTurn(aux, slots) {
					if m.maxTicks > 0 {
						m.err = &Error{Code: ErrTimeOut}
						return 0, false
					}
					goto fail
				}
				pc, pos = fpc, fpos
			case frBackoff:
				ip := &prog[fpc]
				mi := &m.re.matchers[ip.x]
				np := fpos - 1
				if mi.op == opAny && mi.dotAll && np > aux && in[np] == '\n' && in[np-1] == '\r' {
					np--
				}
				if np < aux {
					continue
				}
				if np > aux {
					// ICU's one-step loop saves again; other loops
					// unwind the states they saved.
					w, t := weight-1, 0
					if ip.icuLoop {
						w, t = 1, 1
					}
					if !m.push(fpc, np, frBackoff, aux, w, slots, t) {
						return 0, false
					}
				}
				pc, pos = fpc+1, np
			case frExtend:
				ip := &prog[fpc]
				mi := &m.re.matchers[ip.x]
				k := m.matchOne(mi, fpos)
				if k == 0 {
					continue
				}
				count := aux + 1
				if ip.max < 0 || count < ip.max {
					if !m.push(fpc, fpos+k, frExtend, count, 1, slots, 1) {
						return 0, false
					}
				}
				pc, pos = fpc+1, fpos+k
			}
			break
		}
	}
}

// runSub runs a nested program: an atomic group or a look-around.
func (m *machine) runSub(ip *inst, pos *int, slots []int) bool {
	sub := make([]int, len(slots))
	if ip.sub != subAtomic {
		// ICU saves a state on entering a look-around.
		m.frames++
		defer func() { m.frames-- }()
	}
	if ip.sub == subAhead || ip.sub == subNotAhead {
		// A look-ahead costs ICU a saved state (a look-behind one per
		// start it tries, below).
		if !m.tick(1) {
			return false
		}
	}
	switch ip.sub {
	case subAtomic, subAhead, subNotAhead:
		copy(sub, slots)
		end, ok := m.run(ip.x, *pos, sub, -1)
		if m.err != nil {
			return false
		}
		switch ip.sub {
		case subAtomic:
			if ok {
				copy(slots, sub)
				*pos = end
			}
			return ok
		case subAhead:
			if ok {
				copy(slots, sub)
			}
			return ok
		}
		return !ok
	}
	// Look-behind: try the starts nearest to pos first, as ICU does.
	found := false
	for start := *pos - ip.min; start >= 0 && start >= *pos-ip.max; start-- {
		if !m.tick(1) {
			return false
		}
		copy(sub, slots)
		_, ok := m.run(ip.x, start, sub, *pos)
		if m.err != nil {
			return false
		}
		if ok {
			found = true
			break
		}
	}
	if ip.sub == subBehind {
		if found {
			copy(slots, sub)
		}
		return found
	}
	return !found
}
