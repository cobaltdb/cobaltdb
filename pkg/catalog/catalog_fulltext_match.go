package catalog

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

// MATCH ... AGAINST follows InnoDB's full-text rules: documents and
// searches are split into words (letters, digits and '_'), compared whole
// and case-insensitively; words shorter than innodb_ft_min_token_size (3)
// and InnoDB's default stopwords are not indexed, so they never match.
// NATURAL LANGUAGE MODE (and WITH QUERY EXPANSION) matches rows holding any
// search word. BOOLEAN MODE reads MySQL's operators: +word (required),
// -word (excluded), ~ < > (optional), word* (prefix), "a phrase" (adjacent
// words) and (groups); a required word that is not indexed matches no row,
// and a search of excluded words only matches none. Relevance is not
// computed: the value is true when the row matches.

// ftsMinTokenSize is innodb_ft_min_token_size's default.
const ftsMinTokenSize = 3

// ftsStopwords is INNODB_FT_DEFAULT_STOPWORD.
var ftsStopwords = map[string]bool{
	"a": true, "about": true, "an": true, "are": true, "as": true, "at": true,
	"be": true, "by": true, "com": true, "de": true, "en": true, "for": true,
	"from": true, "how": true, "i": true, "in": true, "is": true, "it": true,
	"la": true, "of": true, "on": true, "or": true, "that": true, "the": true,
	"this": true, "to": true, "was": true, "what": true, "when": true,
	"where": true, "who": true, "will": true, "with": true, "und": true,
	"www": true,
}

func ftsWordRune(r rune) bool {
	return r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// ftsWords splits text into folded words.
func ftsWords(text string) []string {
	var words []string
	start := -1
	for i, r := range text {
		if ftsWordRune(r) {
			if start < 0 {
				start = i
			}
			continue
		}
		if start >= 0 {
			words = append(words, foldString(text[start:i]))
			start = -1
		}
	}
	if start >= 0 {
		words = append(words, foldString(text[start:]))
	}
	return words
}

// ftsIndexed reports whether InnoDB indexes word (long enough, not a
// stopword).
func ftsIndexed(word string) bool {
	return utf8.RuneCountInString(word) >= ftsMinTokenSize && !ftsStopwords[word]
}

// ftsDocument is the words of a row's MATCH columns.
type ftsDocument struct {
	words   map[string]bool
	columns [][]string // per column, in order (phrases do not span columns)
}

func newFTSDocument(texts []string) *ftsDocument {
	d := &ftsDocument{words: map[string]bool{}}
	for _, t := range texts {
		ws := ftsWords(t)
		d.columns = append(d.columns, ws)
		for _, w := range ws {
			d.words[w] = true
		}
	}
	return d
}

func (d *ftsDocument) hasPrefix(p string) bool {
	for w := range d.words {
		if strings.HasPrefix(w, p) {
			return true
		}
	}
	return false
}

func (d *ftsDocument) hasPhrase(phrase []string) bool {
	for _, col := range d.columns {
		for i := 0; i+len(phrase) <= len(col); i++ {
			ok := true
			for j, w := range phrase {
				if col[i+j] != w {
					ok = false
					break
				}
			}
			if ok {
				return true
			}
		}
	}
	return false
}

// ftsTerm is one search term: a word, a prefix, a phrase or a group.
type ftsTerm struct {
	op     byte // '+', '-' or 0 (optional)
	word   string
	prefix bool
	phrase []string
	group  []ftsTerm
}

// matches reports whether the document holds the term; ignored is true
// for a term InnoDB cannot find (not indexed, or an empty group/phrase).
func (t *ftsTerm) matches(d *ftsDocument) (matched, ignored bool) {
	switch {
	case t.group != nil:
		return ftsMatchTerms(t.group, d)
	case t.phrase != nil:
		var indexed []string
		for _, w := range t.phrase {
			if ftsIndexed(w) {
				indexed = append(indexed, w)
			}
		}
		if len(indexed) == 0 {
			return false, true
		}
		return d.hasPhrase(t.phrase), false
	case t.prefix:
		if t.word == "" {
			return false, true
		}
		return d.hasPrefix(t.word), false
	}
	if !ftsIndexed(t.word) {
		return false, true
	}
	return d.words[t.word], false
}

// ftsMatchTerms evaluates a list of boolean-mode terms: every required
// term must match, no excluded one may, and without required terms one
// optional term must. ignored is true when no term could be searched.
func ftsMatchTerms(terms []ftsTerm, d *ftsDocument) (matched, ignored bool) {
	required, optional, optionalHit, searched := false, false, false, false
	for i := range terms {
		t := &terms[i]
		m, ign := t.matches(d)
		switch t.op {
		case '+':
			if ign || !m {
				return false, false
			}
			required, searched = true, true
		case '-':
			if !ign {
				searched = true
				if m {
					return false, false
				}
			}
		default:
			if ign {
				continue
			}
			optional, searched = true, true
			if m {
				optionalHit = true
			}
		}
	}
	if !searched {
		return false, true
	}
	if required {
		return true, false
	}
	return optional && optionalHit, false
}

// parseFTSBoolean reads a BOOLEAN MODE search string.
func parseFTSBoolean(s string) []ftsTerm {
	terms, _ := parseFTSTerms(s, 0)
	return terms
}

func parseFTSTerms(s string, i int) ([]ftsTerm, int) {
	var terms []ftsTerm
	for i < len(s) {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == ')' {
			return terms, i + size
		}
		var op byte
		for r == '+' || r == '-' || r == '~' || r == '<' || r == '>' {
			if r == '+' || r == '-' {
				op = byte(r)
			}
			i += size
			if i >= len(s) {
				return terms, i
			}
			r, size = utf8.DecodeRuneInString(s[i:])
		}
		switch {
		case r == '(':
			group, next := parseFTSTerms(s, i+size)
			terms = append(terms, ftsTerm{op: op, group: group})
			if group == nil {
				terms[len(terms)-1].group = []ftsTerm{}
			}
			i = next
		case r == '"':
			end := strings.IndexByte(s[i+size:], '"')
			text := s[i+size:]
			if end >= 0 {
				text = text[:end]
				i += size + end + 1
			} else {
				i = len(s)
			}
			phrase := ftsWords(text)
			if phrase == nil {
				phrase = []string{}
			}
			terms = append(terms, ftsTerm{op: op, phrase: phrase})
		case ftsWordRune(r):
			start := i
			for i < len(s) {
				r, size = utf8.DecodeRuneInString(s[i:])
				if !ftsWordRune(r) {
					break
				}
				i += size
			}
			t := ftsTerm{op: op, word: foldString(s[start:i])}
			if i < len(s) && s[i] == '*' {
				t.prefix = true
				i++
			}
			terms = append(terms, t)
		default:
			i += size
		}
	}
	return terms, i
}

// fullTextMatches reports whether texts (a row's MATCH columns) match the
// search string in mode.
func fullTextMatches(texts []string, search, mode string) bool {
	d := newFTSDocument(texts)
	var terms []ftsTerm
	if strings.HasPrefix(strings.ToUpper(mode), "BOOLEAN") {
		terms = parseFTSBoolean(search)
	} else {
		for _, w := range ftsWords(search) {
			terms = append(terms, ftsTerm{word: w})
		}
	}
	m, _ := ftsMatchTerms(terms, d)
	return m
}
