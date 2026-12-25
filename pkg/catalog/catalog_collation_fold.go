package catalog

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// foldKind is how a case-insensitive collation compares strings. Each
// kind folds a string into a key whose byte order and equality follow the
// collation's primary weights (case and, for the _ai collations, accents
// ignored). foldNone compares byte-wise.
//
// The kinds differ where MySQL's collations differ (measured on MySQL 8.4):
//   - foldGeneral (utf8mb4_general_ci, utf8mb3_general_ci): one weight per
//     character, 'ı' = 'i', 'ß' = 's'; 'ø', 'đ', 'ł', 'ħ' are letters of
//     their own.
//   - foldUnicode (utf8mb4_unicode_ci, UCA 4.0.0, and the legacy locale
//     _ci collations): 'ı' is a letter after 'i', 'ß' = 'ss', 'œ' = 'oe'.
//   - foldUCA (utf8mb4_0900_ai_ci, utf8mb4_unicode_520_ci): as unicode_ci,
//     and 'ø' = 'o', 'đ' = 'd', 'ł' = 'l', 'æ' = 'ae'.
//   - foldTurkish (utf8mb4_turkish_ci) and foldTurkish0900
//     (utf8mb4_tr_0900_ai_ci): 'ç', 'ğ', 'ı', 'ö', 'ş', 'ü' are letters
//     after 'c', 'g', 'h', 'o', 's', 'u', 'I' is the capital of 'ı' and
//     'İ' of 'i'.
//   - foldCase (the _as_ci collations): case only.
//
// The collations of MySQL's older UCA versions and general_ci are PAD
// SPACE: trailing spaces do not count ('a' = 'a '), so their folds drop
// them (padSpace); the 0900 collations are NO PAD. LIKE compares every
// character either way.
//
// A letter of its own sorting right after a base letter is folded to the
// base letter followed by foldMarker, the largest code point: it sorts
// after every string starting with the base letter and before the next
// letter. LIKE compares character by character, so its fold
// (foldLikeString) turns each such pair into one private-use rune and
// keeps expanding characters ('ß') as they are.
//
// Punctuation is placed as the collation orders it: general_ci weighs a
// letter as its capital, so [ \ ] ^ _ ` come after the letters ('abc' <
// '_'; weighASCII), and the UCA collations weigh punctuation, symbols
// and spaces before the digits and letters ('_' < '-' < '0' < 'a', '“'
// before 'a'), which their folds spell with MySQL's weights
// (ucaFoldTable; ignorable characters fold to nothing).
type foldKind uint8

const (
	foldNone foldKind = iota
	foldGeneral
	foldUnicode
	foldUCA
	foldUnicode520
	foldTurkish
	foldTurkish0900
	foldCase
	foldKinds
)

const foldMarker = '\U0010FFFF'

// supplementaryMarker is the fold of every character past the BMP in the
// collations that weigh them alike (oneSupplementaryWeight) other than
// general_ci: above the BMP's characters, below foldMarker, so 'o😀'
// stays apart from 'ø' ("o" + foldMarker).
const supplementaryMarker = '\U0010FFFE'

// oneSupplementaryWeight reports a collation that gives every character
// past the BMP one weight, as MySQL's general_ci and UCA 4.0.0 collations
// do.
func (k foldKind) oneSupplementaryWeight() bool {
	return k == foldGeneral || k == foldUnicode || k == foldTurkish
}

// collationFoldKind is the fold of a collation name.
func collationFoldKind(name string) foldKind {
	n := strings.ToLower(name)
	if !(strings.HasSuffix(n, "_ci") || n == "nocase") {
		return foldNone
	}
	switch {
	case strings.Contains(n, "_tr_0900"):
		return foldTurkish0900
	case strings.Contains(n, "turkish"):
		return foldTurkish
	case strings.HasSuffix(n, "_as_ci"):
		return foldCase
	case strings.Contains(n, "_520_"):
		return foldUnicode520
	case strings.Contains(n, "_0900_"):
		return foldUCA
	case n == "nocase", strings.Contains(n, "general"), !strings.HasPrefix(n, "utf8"):
		return foldGeneral
	}
	return foldUnicode
}

// columnFoldKind is the fold of a column's collation.
func columnFoldKind(col *ColumnDef) foldKind {
	if col == nil || col.Collation == "" {
		return foldNone
	}
	return collationFoldKind(col.Collation)
}

// foldTables maps the characters each kind does not simply lowercase.
var foldTables [foldKinds]map[rune]string

// likeTables are foldTables for LIKE: one rune per character.
var likeTables [foldKinds]map[rune]rune

func init() {
	ownLetterGeneral := "ØøĐđĦħĿŀŁłŦŧ"
	ownLetterUCA := "Ŧŧ"
	expansions := map[rune]string{
		'ß': "ss", 'œ': "oe", 'Œ': "oe", 'ĳ': "ij", 'Ĳ': "ij", 'ﬁ': "fi",
		'ª': "a", 'º': "o", 'ǅ': "dz", 'ǆ': "dz", 'Ǆ': "dz",
	}
	ucaExtra := map[rune]string{'æ': "ae", 'Æ': "ae", 'ð': "d", 'Ð': "d"}
	base := func(skip string) map[rune]string {
		m := make(map[rune]string, len(accentBase)+16)
		for r, b := range accentBase {
			if !strings.ContainsRune(skip, r) {
				m[r] = string(b)
			}
		}
		return m
	}
	own := func(b rune) string { return string(b) + string(foldMarker) }

	general := base(ownLetterGeneral)
	general['ß'] = "s"
	foldTables[foldGeneral] = general

	unicodeCI := base(ownLetterGeneral)
	for r, s := range expansions {
		unicodeCI[r] = s
	}
	unicodeCI['ı'] = own('i')
	ucaOwnLetters(unicodeCI, own)
	foldTables[foldUnicode] = unicodeCI

	uca := base(ownLetterUCA)
	for r, s := range expansions {
		uca[r] = s
	}
	for r, s := range ucaExtra {
		uca[r] = s
	}
	uca['ı'] = own('i')
	uca['Ŧ'], uca['ŧ'] = own('t'), own('t')
	foldTables[foldUCA] = uca
	foldTables[foldUnicode520] = uca

	turkishLetters := func(m map[rune]string) {
		for _, r := range "çÇ" {
			m[r] = own('c')
		}
		for _, r := range "ğĞ" {
			m[r] = own('g')
		}
		for _, r := range "ıI" {
			m[r] = own('h')
		}
		for _, r := range "öÖ" {
			m[r] = own('o')
		}
		for _, r := range "şŞ" {
			m[r] = own('s')
		}
		for _, r := range "üÜ" {
			m[r] = own('u')
		}
		m['İ'] = "i"
	}
	turkish := base(ownLetterGeneral)
	for r, s := range expansions {
		turkish[r] = s
	}
	// turkish_ci puts its own letters right after the base letter (ö
	// 0F83 after o 0F82) and UCA's further on (ø 0F8D): two markers keep
	// ø after ö and ħ after ı.
	ucaOwnLetters(turkish, func(b rune) string { return own(b) + string(foldMarker) })
	turkishLetters(turkish)
	foldTables[foldTurkish] = turkish

	tr := base(ownLetterUCA)
	for r, s := range expansions {
		tr[r] = s
	}
	for r, s := range ucaExtra {
		tr[r] = s
	}
	tr['Ŧ'], tr['ŧ'] = own('t'), own('t')
	turkishLetters(tr)
	// Accented capital I is I with a mark, so ı in Turkish; ü and ö with
	// a further mark keep their letter.
	for _, r := range "ÌÍÎÏĨĪĬĮǏȈȊ" {
		tr[r] = own('h')
	}
	for _, r := range "ǕǖǗǘǙǚǛǜ" {
		tr[r] = own('u')
	}
	for _, r := range "Ȫȫ" {
		tr[r] = own('o')
	}
	foldTables[foldTurkish0900] = tr

	foldTables[foldCase] = map[rune]string{}

	var generalWeights [128]string
	for _, c := range "[\\]^_`{|}~\x7f" {
		generalWeights[c] = "\x7f" + string(c) // after 'z', in this order
	}
	asciiWeights[foldGeneral] = &generalWeights

	for k := foldGeneral; k < foldKinds; k++ {
		lt := make(map[rune]rune, len(foldTables[k]))
		for r, s := range foldTables[k] {
			first, size := utf8.DecodeRuneInString(s)
			switch {
			case size == len(s):
				lt[r] = first
			case s[size:] == string(foldMarker):
				lt[r] = 0xF0000 + first
			default:
				lt[r] = unicode.ToLower(r) // an expansion: LIKE compares the character
			}
		}
		likeTables[k] = lt
	}
}

// asciiWeights are the replacements weighASCII makes per kind ("" keeps
// the byte).
var asciiWeights [foldKinds]*[128]string

// weighASCII is a folded s with its ASCII bytes replaced so the key's
// byte order is the collation's: general_ci's punctuation after 'z' is
// 0x7f and the character. Letters and digits, folded to lowercase, keep
// their bytes.
func (k foldKind) weighASCII(s string) string {
	w := asciiWeights[k]
	if w == nil {
		return s
	}
	i := 0
	for ; i < len(s); i++ {
		if c := s[i]; c < utf8.RuneSelf && w[c] != "" {
			break
		}
	}
	if i == len(s) {
		return s
	}
	var b strings.Builder
	b.Grow(len(s) + 8)
	b.WriteString(s[:i])
	for ; i < len(s); i++ {
		if c := s[i]; c < utf8.RuneSelf && w[c] != "" {
			b.WriteString(w[c])
		} else {
			b.WriteByte(c)
		}
	}
	return b.String()
}

// padSpace reports whether the collation ignores trailing spaces.
func (k foldKind) padSpace() bool {
	switch k {
	case foldGeneral, foldUnicode, foldUnicode520, foldTurkish:
		return true
	}
	return false
}

// foldString is s as the collation compares it.
func (k foldKind) foldString(s string) string {
	if k == foldNone {
		return s
	}
	if k.padSpace() {
		s = strings.TrimRight(s, " ")
	}
	ascii, upper, punct := true, false, false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= utf8.RuneSelf {
			ascii = false
			break
		}
		switch {
		case 'A' <= c && c <= 'Z':
			upper = true
		case !('a' <= c && c <= 'z' || '0' <= c && c <= '9'):
			punct = true
		}
	}
	var uca map[rune]string
	if !ascii || punct {
		uca = ucaFoldTable(k)
	}
	turkish := k == foldTurkish || k == foldTurkish0900
	if ascii && uca != nil && ucaASCIIFolds(k) != nil && !(turkish && strings.IndexByte(s, 'I') >= 0) {
		return k.foldASCIIPunctuation(s)
	}
	if ascii && uca == nil && !(turkish && strings.IndexByte(s, 'I') >= 0) {
		if upper {
			return k.weighASCII(strings.ToLower(s))
		}
		return k.weighASCII(s)
	}
	table := foldTables[k]
	var b strings.Builder
	b.Grow(len(s) + 8)
	for _, r := range s {
		if r > 0xFFFF && k.oneSupplementaryWeight() {
			// general_ci weighs every character past the BMP as U+FFFD,
			// unicode_ci (UCA 4.0.0) and its locales as one weight above
			// the BMP's: '😀' = '😁'.
			if k == foldGeneral {
				b.WriteRune(0xFFFD)
			} else {
				b.WriteRune(supplementaryMarker)
			}
		} else if m, ok := uca[r]; ok {
			b.WriteString(m)
		} else if m, ok := table[r]; ok {
			if uca == nil {
				b.WriteString(m)
				continue
			}
			for _, mr := range m { // 'ŀ' is 'l' and a middle dot
				if w, ok := uca[mr]; ok {
					b.WriteString(w)
				} else {
					b.WriteRune(mr)
				}
			}
		} else if k == foldGeneral && r >= utf8.RuneSelf {
			// general_ci weighs a letter as its capital: 'Æ' before '×'.
			if u := unicode.ToUpper(r); u < utf8.RuneSelf {
				b.WriteRune(unicode.ToLower(u)) // 'ſ' is 's'
			} else {
				b.WriteRune(u)
			}
		} else {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	out := b.String()
	if uca != nil && k.padSpace() {
		// Trailing characters weighed as a space ('\u00a0') are padding too.
		if sp := uca[' ']; sp != "" {
			for strings.HasSuffix(out, sp) {
				out = out[:len(out)-len(sp)]
			}
		}
	}
	return k.weighASCII(out)
}

// foldASCIIPunctuation is foldString of an ASCII s with punctuation,
// spaces or controls under a UCA kind: letters lowercased, digits kept,
// the rest spelled by ucaASCIIFolds (a character it lacks kept as is).
func (k foldKind) foldASCIIPunctuation(s string) string {
	folds := ucaASCIIFolds(k)
	var b strings.Builder
	b.Grow(len(s) + 16)
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch f := folds[c]; {
		case 'A' <= c && c <= 'Z':
			b.WriteByte(c + 'a' - 'A')
		case f.held:
			b.WriteString(f.fold) // "" for an ignorable character
		default:
			b.WriteByte(c)
		}
	}
	out := b.String()
	if k.padSpace() {
		if sp := folds[' '].fold; sp != "" {
			for strings.HasSuffix(out, sp) {
				out = out[:len(out)-len(sp)]
			}
		}
	}
	return out
}

// foldLikeString is s folded for LIKE: one rune per character, so '_'
// still matches one character.
func (k foldKind) foldLikeString(s string) string {
	if k == foldNone {
		return s
	}
	table := likeTables[k]
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if m, ok := table[r]; ok {
			b.WriteRune(m)
		} else {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

// fold folds string values; other values are returned as they are.
func (k foldKind) fold(v interface{}) interface{} {
	if k == foldNone {
		return v
	}
	if s, ok := toString(v); ok {
		return k.foldString(s)
	}
	if b, ok := v.([]byte); ok {
		return k.foldString(string(b))
	}
	return v
}

// Fold implements query.Folder.
func (k foldKind) Fold(v interface{}) interface{} { return k.fold(v) }

// FoldLike implements query.Folder.
func (k foldKind) FoldLike(v interface{}) interface{} {
	if k == foldNone {
		return v
	}
	if s, ok := toString(v); ok {
		return k.foldLikeString(s)
	}
	if b, ok := v.([]byte); ok {
		return k.foldLikeString(string(b))
	}
	return v
}

// on reports whether the kind folds at all.
func (k foldKind) on() bool { return k != foldNone }

// orFold is k, else o.
func (k foldKind) orFold(o foldKind) foldKind {
	if k != foldNone {
		return k
	}
	return o
}

// CurrentFoldVersion is the version of the folding rules folded index
// keys are built with (IndexDef.FoldVersion). Version 1 folds per
// collation kind (foldKind); indexes from before it folded every
// collation alike ('ı' as 'i', 'ß' kept) and are rebuilt on open.
// Version 2 drops trailing spaces for the PAD SPACE collations. Version
// 3 places ASCII punctuation as the collation orders it (weighASCII).
// Version 4 spells the UCA collations' punctuation, symbols and spaces
// with MySQL's weights (ucaFoldTable).
const CurrentFoldVersion = 4

func foldVersionFor(folded bool) int {
	if folded {
		return CurrentFoldVersion
	}
	return 0
}

// ucaOwnLetters gives the letters UCA 4.0.0 (unicode_ci, turkish_ci)
// sorts right after a base letter their place: 'ø' after 'o', 'æ' after
// 'a'. 'ŀ' is 'l' followed by a middle dot.
func ucaOwnLetters(m map[rune]string, own func(rune) string) {
	for _, p := range []struct {
		letters string
		base    rune
	}{{"Øø", 'o'}, {"Đđ", 'd'}, {"Ħħ", 'h'}, {"Łł", 'l'}, {"Ŧŧ", 't'}, {"Ææ", 'a'}} {
		for _, r := range p.letters {
			m[r] = own(p.base)
		}
	}
	m['Ŀ'], m['ŀ'] = "l\u00b7", "l\u00b7"
}
