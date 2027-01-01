package query

import "strings"

// digestLexer splits a statement into MySQL's lexer tokens
// (sql/sql_lex.cc lex_one_token) for a digest.
type digestLexer struct {
	src         string
	pos         int
	d           *digester
	ansiQuotes  bool
	noBackslash bool
	identNext   bool // after "ident.": the next word is an identifier
	inExec      bool // inside /*!NNNNN ... */
}

func digestIdentChar(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '$' || c >= 0x80
}

func digestDigit(c byte) bool { return c >= '0' && c <= '9' }

func (l *digestLexer) peek(i int) byte {
	if l.pos+i < len(l.src) {
		return l.src[l.pos+i]
	}
	return 0
}

// skipSpace skips whitespace and comments; an executable comment's
// contents are lexed unless its version is past the server's.
func (l *digestLexer) skipSpace() {
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			l.pos++
		case c == '#':
			l.skipLine()
		case IsDashComment(l.src, l.pos):
			l.skipLine()
		case c == '*' && l.peek(1) == '/' && l.inExec:
			l.inExec = false
			l.pos += 2
		case c == '/' && l.peek(1) == '*' && l.peek(2) == '!':
			l.pos += 3
			start := l.pos
			for l.pos < len(l.src) && l.pos-start < 5 && digestDigit(l.src[l.pos]) {
				l.pos++
			}
			if l.pos-start == 5 && atoiDigits(l.src[start:l.pos]) > MySQLVersionID {
				l.skipComment()
				continue
			}
			l.inExec = true
		case c == '/' && l.peek(1) == '*':
			l.pos += 2
			l.skipComment()
		default:
			return
		}
	}
}

func atoiDigits(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		n = n*10 + int(s[i]-'0')
	}
	return n
}

func (l *digestLexer) skipLine() {
	for l.pos < len(l.src) && l.src[l.pos] != '\n' {
		l.pos++
	}
}

func (l *digestLexer) skipComment() {
	if i := strings.Index(l.src[l.pos:], "*/"); i >= 0 {
		l.pos += i + 2
	} else {
		l.pos = len(l.src)
	}
}

func (l *digestLexer) run() {
	for {
		l.skipSpace()
		if l.pos >= len(l.src) || l.d.full {
			return
		}
		l.next()
	}
}

// next reads one token at l.pos and adds it.
func (l *digestLexer) next() {
	c := l.src[l.pos]
	identNext := l.identNext
	l.identNext = false
	switch {
	case c == '`':
		name := l.quoted('`')
		l.d.ident(name)
		l.afterIdent()
	case c == '\'' || c == '"' && !l.ansiQuotes:
		l.quoted(c)
		l.d.value(false)
	case c == '"':
		l.d.ident(l.quoted('"'))
		l.afterIdent()
	case c == '?':
		l.pos++
		l.d.value(false)
	case c == '@':
		l.at()
	case digestDigit(c) || c == '.' && digestDigit(l.peek(1)) && !identNext:
		l.number()
	case digestIdentChar(c):
		l.word(identNext)
	default:
		l.operator(identNext)
	}
}

// afterIdent notes "ident." followed by a name.
func (l *digestLexer) afterIdent() {
	if l.peek(0) == '.' && digestIdentChar(l.peek(1)) {
		l.identNext = true
	}
}

// quoted reads a quoted string or identifier and returns its text.
func (l *digestLexer) quoted(q byte) string {
	l.pos++
	var b strings.Builder
	for l.pos < len(l.src) {
		c := l.src[l.pos]
		if c == '\\' && q != '`' && !l.noBackslash && l.pos+1 < len(l.src) {
			b.WriteByte(l.src[l.pos+1])
			l.pos += 2
			continue
		}
		if c == q {
			if l.peek(1) == q {
				b.WriteByte(q)
				l.pos += 2
				continue
			}
			l.pos++
			return b.String()
		}
		b.WriteByte(c)
		l.pos++
	}
	return b.String()
}

// at reads @ (user variables, @@system variables, user@host).
func (l *digestLexer) at() {
	l.pos++
	l.d.token('@')
	switch c := l.peek(0); {
	case c == '@':
		l.pos++
		l.d.token('@')
		if l.peek(0) == '`' {
			return
		}
		start := l.pos
		for l.pos < len(l.src) && digestIdentChar(l.src[l.pos]) {
			l.pos++
		}
		word := l.src[start:l.pos]
		if word == "" {
			return
		}
		if tok, ok := digestKeywords[strings.ToLower(word)]; ok {
			l.d.token(tok)
		} else {
			l.d.ident(word)
		}
		l.afterIdent()
	case c == '\'' || c == '"' || c == '`':
	default:
		// MY_LEX_HOSTNAME: a user variable's name is a hostname token,
		// a value.
		for l.pos < len(l.src) {
			c := l.src[l.pos]
			if !(digestIdentChar(c) && c != '$' || c == '.' || c == '$') {
				break
			}
			l.pos++
		}
		l.d.value(false)
	}
}

// number reads a numeric literal, or an identifier starting with digits.
func (l *digestLexer) number() {
	start := l.pos
	src := l.src
	if src[l.pos] == '0' && (l.peek(1) == 'x' || l.peek(1) == 'b') {
		hex := l.peek(1) == 'x'
		i := l.pos + 2
		for i < len(src) && (hex && isHexDigit(src[i]) || !hex && (src[i] == '0' || src[i] == '1')) {
			i++
		}
		if i > l.pos+2 && (i >= len(src) || !digestIdentChar(src[i])) {
			l.pos = i
			l.d.value(true)
			return
		}
	}
	for l.pos < len(src) && digestDigit(src[l.pos]) {
		l.pos++
	}
	real := false
	if l.pos < len(src) && src[l.pos] == '.' {
		real = true
		l.pos++
		for l.pos < len(src) && digestDigit(src[l.pos]) {
			l.pos++
		}
	}
	if l.pos < len(src) && (src[l.pos] == 'e' || src[l.pos] == 'E') {
		i := l.pos + 1
		if i < len(src) && (src[i] == '+' || src[i] == '-') {
			i++
		}
		if i < len(src) && digestDigit(src[i]) {
			for i < len(src) && digestDigit(src[i]) {
				i++
			}
			l.pos = i
			l.d.value(true)
			return
		}
	}
	if !real && l.pos < len(src) && digestIdentChar(src[l.pos]) {
		// 1a, 123abc: an identifier (MY_LEX_NUMBER_IDENT).
		l.pos = start
		l.word(true)
		return
	}
	l.d.value(true)
}

// word reads a keyword or an identifier.
func (l *digestLexer) word(identOnly bool) {
	start := l.pos
	for l.pos < len(l.src) && digestIdentChar(l.src[l.pos]) {
		l.pos++
	}
	word := l.src[start:l.pos]
	next := l.peek(0)
	if !identOnly && next == '\'' && len(word) == 1 {
		switch word[0] {
		case 'x', 'X', 'b', 'B':
			l.quoted('\'')
			l.d.value(true)
			return
		case 'n', 'N':
			l.quoted('\'')
			l.d.value(false)
			return
		}
	}
	if identOnly || next == '.' && digestIdentChar(l.peek(1)) {
		l.d.ident(word)
		l.afterIdent()
		return
	}
	lower := strings.ToLower(word)
	tok, ok := digestKeywords[lower]
	if !ok && next == '(' {
		tok, ok = digestFunctions[lower]
	}
	if ok {
		l.keyword(tok)
		return
	}
	if lower[0] == '_' && isCharsetIntroducer(lower[1:]) {
		l.d.token(dtokUnderscoreCharset)
		return
	}
	l.d.ident(word)
}

// keyword adds a keyword token with the lexer's special cases.
func (l *digestLexer) keyword(tok uint16) {
	switch tok {
	case dtokWith:
		// WITH ROLLUP is one token.
		save := l.pos
		l.skipSpace()
		i := l.pos
		for i < len(l.src) && digestIdentChar(l.src[i]) {
			i++
		}
		if t, ok := digestKeywords[strings.ToLower(l.src[l.pos:i])]; ok && t == dtokRollupSym {
			l.pos = i
			l.d.token(dtokWithRollupSym)
			return
		}
		l.pos = save
	case dtokNullSym:
		if l.nullIsLiteral() {
			l.d.token(tok)
			l.d.reduceNull()
			return
		}
	}
	l.d.token(tok)
	if digestHintable[tok] {
		l.hints()
	}
}

// nullIsLiteral tells a NULL the grammar reads as a literal (and the
// digest prints as ?) from IS [NOT] NULL and the NULL / NOT NULL of a
// column definition, which follow a type, its length, an identifier or
// another attribute.
func (l *digestLexer) nullIsLiteral() bool {
	t := l.d.last(2)
	if t[0] == dtokIs || t[0] == dtokNotSym && t[1] == dtokIs {
		return false
	}
	if !l.definesColumns() {
		return true
	}
	if t[0] == dtokNotSym {
		return false
	}
	return digestStartsExpr[t[0]] || digestOperatorTokens[t[0]]
}

// definesColumns tells a CREATE or ALTER statement.
func (l *digestLexer) definesColumns() bool {
	if len(l.d.buf) < 2 {
		return false
	}
	first := l.d.tokenAt(0)
	return first == dtokCreate || first == dtokAlter
}

// reduceNull folds a literal NULL into a value (digest_reduce_token).
func (d *digester) reduceNull() {
	if d.full || len(d.buf)-2 < d.lastID {
		return
	}
	d.drop(1)
	d.store(dtokGenericValue)
	t := d.last(3)
	if (t[2] == dtokGenericValue || t[2] == dtokGenericValueList) && t[1] == ',' && t[0] == dtokGenericValue {
		d.drop(3)
		d.store(dtokGenericValueList)
	}
}

// hints reads an optimizer hint comment after SELECT, INSERT, UPDATE,
// DELETE or REPLACE.
func (l *digestLexer) hints() {
	save := l.pos
	for l.pos < len(l.src) && strings.IndexByte(" \t\r\n\f\v", l.src[l.pos]) >= 0 {
		l.pos++
	}
	if !strings.HasPrefix(l.src[l.pos:], "/*+") {
		l.pos = save
		return
	}
	end := strings.Index(l.src[l.pos+3:], "*/")
	if end < 0 {
		l.pos = save
		return
	}
	body := l.src[l.pos+3 : l.pos+3+end]
	l.pos += 3 + end + 2
	l.d.token(dtokHintCommentOpen)
	hl := digestLexer{src: body, d: l.d, ansiQuotes: l.ansiQuotes, noBackslash: l.noBackslash}
	hl.runHints()
	l.d.token(dtokHintCommentClose)
}

// runHints lexes a hint comment's body with the hint keywords.
func (l *digestLexer) runHints() {
	for {
		l.skipSpace()
		if l.pos >= len(l.src) || l.d.full {
			return
		}
		c := l.src[l.pos]
		switch {
		case c == '`':
			l.d.ident(l.quoted('`'))
		case c == '\'' || c == '"':
			l.quoted(c)
			l.d.value(false)
		case digestDigit(c):
			for l.pos < len(l.src) && digestIdentChar(l.src[l.pos]) {
				l.pos++
			}
			l.d.value(true)
		case digestIdentChar(c):
			start := l.pos
			for l.pos < len(l.src) && digestIdentChar(l.src[l.pos]) {
				l.pos++
			}
			word := l.src[start:l.pos]
			if tok, ok := digestHintKeywords[strings.ToLower(word)]; ok {
				l.d.token(tok)
			} else {
				l.d.ident(word)
			}
		case c == ')':
			l.pos++
			l.d.closeParen()
		default:
			l.pos++
			l.d.token(uint16(c))
		}
	}
}

// operator reads punctuation and operators.
func (l *digestLexer) operator(identNext bool) {
	for _, op := range [...]string{"<=>", "->>", "<=", ">=", "<>", "!=", "<<", ">>", "&&", "||", ":=", "->", "<", ">", "="} {
		if !strings.HasPrefix(l.src[l.pos:], op) {
			continue
		}
		l.pos += len(op)
		switch op {
		case "||":
			l.d.token(dtokOr2Sym) // PIPES_AS_CONCAT off
		case ":=":
			l.d.token(dtokSetVar)
		case "->":
			l.d.token(dtokJsonSeparatorSym)
		case "->>":
			l.d.token(dtokJsonUnquotedSeparatorSym)
		default:
			l.d.token(digestOperators[op])
		}
		return
	}
	c := l.src[l.pos]
	l.pos++
	switch c {
	case ')':
		l.d.closeParen()
	case '.':
		l.d.token('.')
		// "ident." keeps the next word an identifier.
		l.identNext = identNext
	default:
		l.d.token(uint16(c))
	}
}
