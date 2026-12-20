package icuregex

import (
	"sort"
	"strings"
	"sync"
	"unicode"
)

// charSet is a set of code points as sorted, disjoint, non-adjacent
// ranges.
type charSet struct {
	r []rng
}

type rng struct{ lo, hi rune }

const maxRune = unicode.MaxRune

func (s *charSet) contains(c rune) bool {
	r := s.r
	i := sort.Search(len(r), func(i int) bool { return r[i].hi >= c })
	return i < len(r) && r[i].lo <= c
}

// containsFold reports whether c or a character of its simple case
// folding orbit is in s, as ICU's case-insensitive sets close over case.
func (s *charSet) containsFold(c rune) bool {
	if s.contains(c) {
		return true
	}
	for f := unicode.SimpleFold(c); f != c; f = unicode.SimpleFold(f) {
		if s.contains(f) {
			return true
		}
	}
	return false
}

func (s *charSet) addRange(lo, hi rune) {
	s.r = append(s.r, rng{lo, hi})
}

func (s *charSet) addSet(o *charSet) {
	s.r = append(s.r, o.r...)
}

func (s *charSet) addTable(t *unicode.RangeTable) {
	for _, x := range t.R16 {
		if x.Stride == 1 {
			s.addRange(rune(x.Lo), rune(x.Hi))
			continue
		}
		for c := rune(x.Lo); c <= rune(x.Hi); c += rune(x.Stride) {
			s.addRange(c, c)
		}
	}
	for _, x := range t.R32 {
		if x.Stride == 1 {
			s.addRange(rune(x.Lo), rune(x.Hi))
			continue
		}
		for c := rune(x.Lo); c <= rune(x.Hi); c += rune(x.Stride) {
			s.addRange(c, c)
		}
	}
}

// normalize sorts and merges the ranges.
func (s *charSet) normalize() *charSet {
	r := s.r
	if len(r) < 2 {
		return s
	}
	sort.Slice(r, func(i, j int) bool { return r[i].lo < r[j].lo })
	out := r[:1]
	for _, x := range r[1:] {
		last := &out[len(out)-1]
		if x.lo <= last.hi+1 {
			if x.hi > last.hi {
				last.hi = x.hi
			}
			continue
		}
		out = append(out, x)
	}
	s.r = out
	return s
}

func (s *charSet) complement() *charSet {
	s.normalize()
	out := &charSet{}
	next := rune(0)
	for _, x := range s.r {
		if x.lo > next {
			out.addRange(next, x.lo-1)
		}
		next = x.hi + 1
	}
	if next <= maxRune {
		out.addRange(next, maxRune)
	}
	return out
}

func (s *charSet) intersect(o *charSet) *charSet {
	s.normalize()
	o.normalize()
	out := &charSet{}
	i, j := 0, 0
	for i < len(s.r) && j < len(o.r) {
		a, b := s.r[i], o.r[j]
		lo, hi := max(a.lo, b.lo), min(a.hi, b.hi)
		if lo <= hi {
			out.addRange(lo, hi)
		}
		if a.hi < b.hi {
			i++
		} else {
			j++
		}
	}
	return out
}

func (s *charSet) minus(o *charSet) *charSet {
	return s.intersect(o.complement())
}

func (s *charSet) clone() *charSet {
	return &charSet{r: append([]rng(nil), s.r...)}
}

func tableSet(tables ...*unicode.RangeTable) *charSet {
	s := &charSet{}
	for _, t := range tables {
		s.addTable(t)
	}
	return s.normalize()
}

func runesSet(rs ...rune) *charSet {
	s := &charSet{}
	for _, c := range rs {
		s.addRange(c, c)
	}
	return s.normalize()
}

func union(sets ...*charSet) *charSet {
	s := &charSet{}
	for _, o := range sets {
		s.addSet(o)
	}
	return s.normalize()
}

// The classes ICU's escapes and POSIX names stand for.
var (
	alphabeticSet = union(tableSet(unicode.Lu, unicode.Ll, unicode.Lt, unicode.Lm, unicode.Lo, unicode.Nl, unicode.Other_Alphabetic))
	// wordSet is ICU's \w: [\p{Alphabetic}\p{Mark}\p{Nd}\p{Pc}\u200c\u200d].
	wordSet  = union(alphabeticSet, tableSet(unicode.M, unicode.Nd, unicode.Pc), runesSet(0x200C, 0x200D))
	digitSet = tableSet(unicode.Nd)
	// spaceSet is ICU's \s, White_Space.
	spaceSet = tableSet(unicode.White_Space)
	// horizSpaceSet is \h: Space_Separator and tab.
	horizSpaceSet = union(tableSet(unicode.Zs), runesSet('\t'))
	// lineTermSet is \v: the line terminators.
	lineTermSet = runesSet('\n', 0x0B, '\f', '\r', 0x85, 0x2028, 0x2029)
	// graphemeExtendSet and formatSet are skipped by word boundaries.
	graphemeExtendSet = tableSet(unicode.Mn, unicode.Me, unicode.Other_Grapheme_Extend)
	formatSet         = tableSet(unicode.Cf)
	upperSet          = tableSet(unicode.Lu, unicode.Other_Uppercase)
	lowerSet          = tableSet(unicode.Ll, unicode.Other_Lowercase)
)

// posixClasses are the [:name:] classes MySQL's ICU gives, as measured
// against MySQL 8.4.
var posixClasses = map[string]*charSet{
	"alpha":  alphabeticSet,
	"upper":  upperSet,
	"lower":  lowerSet,
	"digit":  digitSet,
	"alnum":  union(alphabeticSet, digitSet),
	"punct":  tableSet(unicode.P),
	"space":  spaceSet,
	"blank":  horizSpaceSet,
	"cntrl":  tableSet(unicode.Cc),
	"xdigit": union(digitSet, runesSet('a', 'b', 'c', 'd', 'e', 'f', 'A', 'B', 'C', 'D', 'E', 'F')),
	"word":   wordSet,
	"graph":  union(spaceSet, tableSet(unicode.Cc, unicode.Cs), unassignedSet()).complement(),
	"print":  union(union(spaceSet, tableSet(unicode.Cc, unicode.Cs), unassignedSet()).complement(), horizSpaceSet),
}

// generalCategoryNames maps long General_Category names to Go's short
// ones.
var generalCategoryNames = map[string]string{
	"letter": "L", "casedletter": "LC", "uppercaseletter": "Lu", "lowercaseletter": "Ll",
	"titlecaseletter": "Lt", "modifierletter": "Lm", "otherletter": "Lo",
	"mark": "M", "combiningmark": "M", "nonspacingmark": "Mn", "spacingmark": "Mc", "enclosingmark": "Me",
	"number": "N", "decimalnumber": "Nd", "letternumber": "Nl", "othernumber": "No",
	"punctuation": "P", "connectorpunctuation": "Pc", "dashpunctuation": "Pd", "openpunctuation": "Ps",
	"closepunctuation": "Pe", "initialpunctuation": "Pi", "finalpunctuation": "Pf", "otherpunctuation": "Po",
	"symbol": "S", "mathsymbol": "Sm", "currencysymbol": "Sc", "modifiersymbol": "Sk", "othersymbol": "So",
	"separator": "Z", "spaceseparator": "Zs", "lineseparator": "Zl", "paragraphseparator": "Zp",
	"other": "C", "control": "Cc", "format": "Cf", "surrogate": "Cs", "privateuse": "Co", "unassigned": "Cn",
}

// looseName folds a property name as ICU's loose matching does: case,
// spaces, underscores and hyphens are ignored.
func looseName(s string) string {
	var b strings.Builder
	for _, c := range s {
		switch c {
		case ' ', '_', '-', '\t':
			continue
		}
		b.WriteRune(unicode.ToLower(c))
	}
	return b.String()
}

var (
	looseCategories = map[string]*unicode.RangeTable{}
	looseScripts    = map[string]*unicode.RangeTable{}
	looseProperties = map[string]*unicode.RangeTable{}
)

func init() {
	for name, t := range unicode.Categories {
		looseCategories[looseName(name)] = t
	}
	for long, short := range generalCategoryNames {
		if t, ok := unicode.Categories[short]; ok {
			looseCategories[long] = t
		}
	}
	for name, t := range unicode.Scripts {
		looseScripts[looseName(name)] = t
	}
	for name, t := range unicode.Properties {
		looseProperties[looseName(name)] = t
	}
}

// propertySet resolves the body of \p{...} or [:...:]; ok is false for a
// name ICU does not know.
func propertySet(name string) (*charSet, bool) {
	if k, v, found := strings.Cut(name, "="); found {
		key, val := looseName(k), looseName(v)
		switch key {
		case "gc", "generalcategory":
			if t, ok := looseCategories[val]; ok {
				return tableSet(t), true
			}
			if val == "lc" || val == "casedletter" {
				return tableSet(unicode.Lu, unicode.Ll, unicode.Lt), true
			}
		case "sc", "script", "scx", "scriptextensions":
			if t, ok := looseScripts[val]; ok {
				return tableSet(t), true
			}
		}
		return nil, false
	}
	n := looseName(name)
	switch n {
	case "any":
		return &charSet{r: []rng{{0, maxRune}}}, true
	case "ascii":
		return &charSet{r: []rng{{0, 0x7F}}}, true
	case "assigned":
		return unassignedSet().complement(), true
	case "alphabetic", "alpha":
		return alphabeticSet, true
	case "whitespace", "space":
		return spaceSet, true
	case "uppercase", "upper":
		return upperSet, true
	case "lowercase", "lower":
		return lowerSet, true
	case "lc", "casedletter":
		return tableSet(unicode.Lu, unicode.Ll, unicode.Lt), true
	case "cn", "unassigned":
		// Go's tables have no Cn; it is what no other category holds.
		return unassignedSet(), true
	}
	if p, ok := posixClasses[n]; ok {
		return p, true
	}
	if t, ok := looseCategories[n]; ok {
		return tableSet(t), true
	}
	if t, ok := looseScripts[n]; ok {
		return tableSet(t), true
	}
	if t, ok := looseProperties[n]; ok {
		return tableSet(t), true
	}
	return nil, false
}

func unassignedSet() *charSet {
	all := &charSet{}
	for _, t := range unicode.Categories {
		if len(t.R16)+len(t.R32) > 0 {
			all.addTable(t)
		}
	}
	return all.normalize().complement()
}

var (
	casedOnce sync.Once
	casedSet  *charSet
)

// cased is the set of code points with other simple case forms.
func cased() *charSet {
	casedOnce.Do(func() {
		s := &charSet{}
		for c := rune(0); c <= 0x1FFFF; c++ {
			if unicode.SimpleFold(c) != c {
				s.addRange(c, c)
			}
		}
		casedSet = s.normalize()
	})
	return casedSet
}

// closeOver adds the other case forms of s's characters, as ICU closes
// each part of a case-insensitive set before negating or combining it.
func closeOver(s *charSet) *charSet {
	in := s.clone().intersect(cased())
	if len(in.r) == 0 {
		return s
	}
	out := s.clone()
	for _, x := range in.r {
		for c := x.lo; c <= x.hi; c++ {
			for f := unicode.SimpleFold(c); f != c; f = unicode.SimpleFold(f) {
				out.addRange(f, f)
			}
		}
	}
	return out.normalize()
}
