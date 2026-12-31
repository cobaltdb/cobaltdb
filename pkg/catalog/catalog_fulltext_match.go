package catalog

import (
	"math"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// MATCH ... AGAINST follows InnoDB's full-text rules: documents and
// searches are split into words (letters, digits and '_'), compared whole
// and case-insensitively; words shorter than innodb_ft_min_token_size (3)
// and InnoDB's default stopwords are not indexed, so they never match.
// NATURAL LANGUAGE MODE (and WITH QUERY EXPANSION) matches rows holding any
// search word. BOOLEAN MODE reads MySQL's operators: +word (required),
// -word (excluded), ~ < > (optional), word* (prefix), "a phrase" (adjacent
// words) and (groups); a required word that is not indexed matches no row,
// and a search of excluded words only matches none. MATCH's value is
// InnoDB's relevance when the statement's FULLTEXT index is known
// (prepareFullTextStats): the sum over the search terms of the term's
// count in the row times IDF squared, IDF = log10(rows / rows holding the
// term) (log10(1.0001) when every row holds it), in single precision;
// else true when the row matches.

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
			words = append(words, ftsFoldString(text[start:i]))
			start = -1
		}
	}
	if start >= 0 {
		words = append(words, ftsFoldString(text[start:]))
	}
	return words
}

// ftsIndexed reports whether InnoDB indexes word (long enough, not a
// stopword).
func ftsIndexed(word string) bool {
	return utf8.RuneCountInString(word) >= ftsMinTokenSize && !ftsStopwords[word]
}

// ftsParser is the parser of a FULLTEXT index: 0 for InnoDB's word
// parser, n for the ngram parser (WITH PARSER ngram, ngram_token_size n),
// which indexes every n characters of a word (for Chinese, Japanese and
// Korean text without spaces: '数据库' holds '数据' and '据库').
type ftsParser int

// ftsNgramTokenSize is ngram_token_size's default.
const ftsNgramTokenSize = 2

// words splits text into the parser's folded tokens.
func (p ftsParser) words(text string) []string {
	ws := ftsWords(text)
	if p <= 0 {
		return ws
	}
	var out []string
	for _, w := range ws {
		runes := []rune(w)
		for i := 0; i+int(p) <= len(runes); i++ {
			out = append(out, string(runes[i:i+int(p)]))
		}
	}
	return out
}

// indexed reports whether the parser indexes token w.
func (p ftsParser) indexed(w string) bool {
	if p <= 0 {
		return ftsIndexed(w)
	}
	return utf8.RuneCountInString(w) == int(p) && !ftsStopwords[w]
}

// ftsDocument is the words of a row's MATCH columns.
type ftsDocument struct {
	words   map[string]bool
	columns [][]string // per column, in order (phrases do not span columns)
	parser  ftsParser
}

func newFTSDocument(texts []string, parser ftsParser) *ftsDocument {
	d := &ftsDocument{words: map[string]bool{}, parser: parser}
	for _, t := range texts {
		ws := parser.words(t)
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
			if d.parser.indexed(w) {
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
	if !d.parser.indexed(t.word) {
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
func parseFTSBoolean(s string, parser ftsParser) []ftsTerm {
	terms, _ := parseFTSTerms(s, 0, parser)
	return terms
}

func parseFTSTerms(s string, i int, parser ftsParser) ([]ftsTerm, int) {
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
			group, next := parseFTSTerms(s, i+size, parser)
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
			phrase := parser.words(text)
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
			t := ftsTerm{op: op, word: ftsFoldString(s[start:i])}
			if i < len(s) && s[i] == '*' {
				t.prefix = true
				i++
			}
			if parser > 0 && !t.prefix {
				// The ngram parser searches a longer word as the phrase of
				// its n-grams.
				if grams := parser.words(t.word); len(grams) > 1 {
					t.phrase, t.word = grams, ""
				}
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
func fullTextMatches(texts []string, search, mode string, parser ftsParser) bool {
	d := newFTSDocument(texts, parser)
	var terms []ftsTerm
	if strings.HasPrefix(strings.ToUpper(mode), "BOOLEAN") {
		terms = parseFTSBoolean(search, parser)
	} else {
		for _, w := range parser.words(search) {
			terms = append(terms, ftsTerm{word: w})
		}
	}
	m, _ := ftsMatchTerms(terms, d)
	return m
}

// ftsStats are the document counts relevance needs: rows (documents) of
// the table and, per search term, how many rows hold it.
type ftsStats struct {
	docs   int
	df     map[string]int // term key (ftsTermKey) -> rows holding it
	parser ftsParser      // the FULLTEXT index's parser
}

// ftsStatsKey identifies a MATCH by its columns, search and mode (the
// statement's expressions are copied by rewrites, so not by node).
func ftsStatsKey(expr *query.MatchExpr, pattern string) string {
	var b strings.Builder
	for _, c := range expr.Columns {
		b.WriteString(strings.ToLower(exprToSQL(c)))
		b.WriteByte(',')
	}
	b.WriteString("|" + strings.ToUpper(expr.Mode) + "|" + pattern)
	return b.String()
}

// ftsTermKey names a term in ftsStats.df.
func ftsTermKey(t *ftsTerm) string {
	switch {
	case t.phrase != nil:
		return "\"" + strings.Join(t.phrase, " ")
	case t.prefix:
		return t.word + "*"
	}
	return t.word
}

// ftsSearchTerms lists the terms that count toward relevance: every
// indexed word of a natural language search; a boolean search's terms
// that are not excluded (groups flattened).
func ftsSearchTerms(pattern, mode string, parser ftsParser) []ftsTerm {
	if !strings.HasPrefix(strings.ToUpper(mode), "BOOLEAN") {
		var out []ftsTerm
		for _, w := range parser.words(pattern) {
			if parser.indexed(w) {
				out = append(out, ftsTerm{word: w})
			}
		}
		return out
	}
	var out []ftsTerm
	var walk func(ts []ftsTerm)
	walk = func(ts []ftsTerm) {
		for _, t := range ts {
			switch {
			case t.op == '-':
			case t.group != nil:
				walk(t.group)
			case t.phrase != nil || t.prefix || parser.indexed(t.word):
				out = append(out, t)
			}
		}
	}
	walk(parseFTSBoolean(pattern, parser))
	return out
}

// ftsCount is how often term t occurs in document d.
func ftsCount(t *ftsTerm, d *ftsDocument) int {
	n := 0
	for _, col := range d.columns {
		switch {
		case t.phrase != nil:
			if len(t.phrase) == 0 {
				continue
			}
			for i := 0; i+len(t.phrase) <= len(col); i++ {
				match := true
				for j, w := range t.phrase {
					if col[i+j] != w {
						match = false
						break
					}
				}
				if match {
					n++
				}
			}
		case t.prefix:
			for _, w := range col {
				if strings.HasPrefix(w, t.word) {
					n++
				}
			}
		default:
			for _, w := range col {
				if w == t.word {
					n++
				}
			}
		}
	}
	return n
}

// fullTextRelevance is MATCH's value for a row: 0 when it does not match,
// else InnoDB's relevance (never 0 for a match).
func fullTextRelevance(texts []string, pattern, mode string, stats *ftsStats) float64 {
	if !fullTextMatches(texts, pattern, mode, stats.parser) {
		return 0
	}
	d := newFTSDocument(texts, stats.parser)
	// InnoDB adds each term's rank in single precision (fts_rank_t).
	var rank float32
	for _, t := range ftsSearchTerms(pattern, mode, stats.parser) {
		tf := ftsCount(&t, d)
		if tf == 0 {
			continue
		}
		n := stats.df[ftsTermKey(&t)]
		idf := math.Log10(1.0001)
		if n > 0 && n < stats.docs {
			idf = math.Log10(float64(stats.docs) / float64(n))
		}
		rank += float32(float64(tf) * idf * idf)
	}
	if rank == 0 {
		rank = float32(math.Log10(1.0001) * math.Log10(1.0001))
	}
	return float64(rank)
}

// fullTextStatsFor is the statement's statistics for expr, or nil.
func (c *Catalog) fullTextStatsFor(expr *query.MatchExpr, pattern string) *ftsStats {
	v, ok := c.subqueryCaches.Load(goroutineID())
	if !ok {
		return nil
	}
	sc := v.(*subqueryCache)
	sc.mu.Lock()
	defer sc.mu.Unlock()
	return sc.fts[ftsStatsKey(expr, pattern)]
}

// prepareFullTextStats counts, for each MATCH of stmt (its own clauses,
// not subqueries) whose columns a FULLTEXT index covers, the table's rows
// and the rows holding each search term, and keeps them in the statement's
// cache for fullTextStatsFor. The rows are read by a SELECT of the
// columns, so a transaction sees its own writes.
func (c *Catalog) prepareFullTextStats(stmt *query.SelectStmt, args []interface{}) {
	v, ok := c.subqueryCaches.Load(goroutineID())
	if !ok {
		return
	}
	sc := v.(*subqueryCache)
	var found []*query.MatchExpr
	var find func(e query.Expression, depth int)
	find = func(e query.Expression, depth int) {
		if e == nil || depth > 32 {
			return
		}
		switch x := e.(type) {
		case *query.MatchExpr:
			found = append(found, x)
		case *query.AliasExpr:
			find(x.Expr, depth+1)
		case *query.BinaryExpr:
			find(x.Left, depth+1)
			find(x.Right, depth+1)
		case *query.UnaryExpr:
			find(x.Expr, depth+1)
		case *query.FunctionCall:
			for _, a := range x.Args {
				find(a, depth+1)
			}
		case *query.CaseExpr:
			find(x.Expr, depth+1)
			for _, w := range x.Whens {
				find(w.Condition, depth+1)
				find(w.Result, depth+1)
			}
			find(x.Else, depth+1)
		}
	}
	var findWhere func(e query.Expression, depth int)
	findWhere = func(e query.Expression, depth int) {
		if e == nil || depth > 32 {
			return
		}
		switch x := e.(type) {
		case *query.MatchExpr:
			// Pure boolean predicate in WHERE (e.g. WHERE MATCH(...) AGAINST(...)):
			// only match truthiness is observed, never the float relevance score,
			// so skip the redundant full-table IDF scan.
			return
		case *query.UnaryExpr:
			if x.Operator == query.TokenNot {
				findWhere(x.Expr, depth+1)
				return
			}
			find(x.Expr, depth+1)
		case *query.BinaryExpr:
			if x.Operator == query.TokenAnd || x.Operator == query.TokenOr {
				findWhere(x.Left, depth+1)
				findWhere(x.Right, depth+1)
				return
			}
			// Comparisons or arithmetic on MATCH (e.g. MATCH(...) > 0.5) observe the score.
			find(x.Left, depth+1)
			find(x.Right, depth+1)
		default:
			find(e, depth+1)
		}
	}
	for _, col := range stmt.Columns {
		find(col, 0)
	}
	findWhere(stmt.Where, 0)
	find(stmt.Having, 0)
	for _, ob := range stmt.OrderBy {
		if ob != nil {
			find(ob.Expr, 0)
		}
	}
	for _, m := range found {
		pv, err := evaluateExpression(c, nil, nil, m.Pattern, args)
		if err != nil || pv == nil {
			continue
		}
		pattern := ValueToStringKey(pv)
		key := ftsStatsKey(m, pattern)
		sc.mu.Lock()
		_, done := sc.fts[key]
		sc.mu.Unlock()
		if done {
			continue
		}
		table, cols, parser := c.fullTextIndexTable(m)
		if table == "" {
			continue
		}
		terms := ftsSearchTerms(pattern, m.Mode, parser)
		stats, ok := c.fullTextStatsByWord(m, table, cols, terms, parser)
		if !ok {
			stats, ok = c.fullTextStatsByScan(table, cols, terms, parser)
		}
		if !ok {
			continue
		}
		sc.mu.Lock()
		if sc.fts == nil {
			sc.fts = make(map[string]*ftsStats)
		}
		sc.fts[key] = stats
		sc.mu.Unlock()
	}
}

// fullTextIndexTable is the table, columns and parser of the FULLTEXT
// index covering a MATCH's columns ("" when none does).
func (c *Catalog) fullTextIndexTable(m *query.MatchExpr) (string, []string, ftsParser) {
	names := make([]string, len(m.Columns))
	for i, e := range m.Columns {
		switch x := e.(type) {
		case *query.Identifier:
			names[i] = x.Name
		case *query.QualifiedIdentifier:
			names[i] = x.Column
		default:
			return "", nil, 0
		}
	}
	for _, idx := range c.ftsIndexes {
		if len(idx.Columns) != len(names) {
			continue
		}
		same := true
		for i, col := range idx.Columns {
			if !strings.EqualFold(col, names[i]) {
				same = false
				break
			}
		}
		if same {
			var parser ftsParser
			if strings.EqualFold(idx.Parser, "ngram") {
				parser = ftsNgramTokenSize
			}
			return idx.TableName, idx.Columns, parser
		}
	}
	return "", nil, 0
}

var ftsStatsByWordOff bool

// SetFullTextStatsByWord turns fullTextStatsByWord on or off and returns a
// function restoring the previous setting (tests).
func SetFullTextStatsByWord(on bool) func() {
	old := ftsStatsByWordOff
	ftsStatsByWordOff = !on
	return func() { ftsStatsByWordOff = old }
}

// fullTextStatsByScan counts the rows and the rows holding each term by
// reading every row's MATCH columns.
func (c *Catalog) fullTextStatsByScan(table string, cols []string, terms []ftsTerm, parser ftsParser) (*ftsStats, bool) {
	exprs := make([]query.Expression, len(cols))
	for i, col := range cols {
		exprs[i] = &query.Identifier{Name: col}
	}
	_, rows, err := c.selectLocked(&query.SelectStmt{Columns: exprs, From: &query.TableRef{Name: table}}, nil)
	if err != nil {
		return nil, false
	}
	stats := &ftsStats{docs: len(rows), df: make(map[string]int, len(terms)), parser: parser}
	stats.countTerms(rows, terms)
	return stats, true
}

// fullTextStatsByWord counts the same as fullTextStatsByScan when every
// term is one indexed word of the default parser: the rows by COUNT(*),
// and each word's rows among those a boolean MATCH of the word returns,
// which the postings narrow (ftsCandidateKeys) instead of every row being
// read and split into words for each relevance query. The statements see
// what the caller's statement sees (its transaction's writes included).
func (c *Catalog) fullTextStatsByWord(m *query.MatchExpr, table string, cols []string, terms []ftsTerm, parser ftsParser) (*ftsStats, bool) {
	if parser != 0 || ftsStatsByWordOff {
		return nil, false
	}
	for i := range terms {
		t := &terms[i]
		if t.group != nil || t.phrase != nil || t.prefix || !parser.indexed(t.word) {
			return nil, false
		}
	}
	// Only while the postings narrow every word's MATCH: otherwise each
	// would read every row, where the scan reads them once for all words.
	idx, _ := c.matchFTSIndexFor(table, m)
	narrowed := false
	c.withFTSPostings(idx, c.tables[table], parser, func(postings map[string][]string, docs int) {
		narrowed = true
		for i := range terms {
			if docs >= 64 && len(postings[terms[i].word]) > docs/2 { // as ftsCandidatesFrom
				narrowed = false
			}
		}
	})
	if !narrowed {
		return nil, false
	}
	_, rows, err := c.selectLocked(&query.SelectStmt{
		Columns: []query.Expression{&query.FunctionCall{Name: "COUNT", Args: []query.Expression{&query.StarExpr{}}}},
		From:    &query.TableRef{Name: table},
	}, nil)
	if err != nil || len(rows) != 1 || len(rows[0]) != 1 {
		return nil, false
	}
	n, ok := rows[0][0].(int64)
	if !ok {
		return nil, false
	}
	stats := &ftsStats{docs: int(n), df: make(map[string]int, len(terms)), parser: parser}
	exprs := make([]query.Expression, len(cols))
	for i, col := range cols {
		exprs[i] = &query.Identifier{Name: col}
	}
	done := make(map[string]bool, len(terms))
	for i := range terms {
		key := ftsTermKey(&terms[i])
		if done[key] {
			continue
		}
		done[key] = true
		_, rows, err := c.selectLocked(&query.SelectStmt{
			Columns: exprs,
			From:    &query.TableRef{Name: table},
			Where: &query.MatchExpr{
				Columns: exprs,
				Pattern: &query.StringLiteral{Value: terms[i].word},
				Mode:    "BOOLEAN MODE",
			},
		}, nil)
		if err != nil {
			return nil, false
		}
		var same []ftsTerm // a word written twice counts twice, as by the scan
		for j := range terms {
			if ftsTermKey(&terms[j]) == key {
				same = append(same, terms[j])
			}
		}
		stats.countTerms(rows, same)
	}
	return stats, true
}

// countTerms adds to df the rows holding each term.
func (stats *ftsStats) countTerms(rows [][]interface{}, terms []ftsTerm) {
	for _, row := range rows {
		texts := make([]string, 0, len(row))
		for _, val := range row {
			if val != nil {
				texts = append(texts, ValueToStringKey(val))
			}
		}
		d := newFTSDocument(texts, stats.parser)
		for i := range terms {
			if ftsCount(&terms[i], d) > 0 {
				stats.df[ftsTermKey(&terms[i])]++
			}
		}
	}
}
