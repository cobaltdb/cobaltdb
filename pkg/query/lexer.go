package query

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/cobaltdb/cobaltdb/pkg/charset"
)

// Statement size limits. They match the MySQL server's default
// max_allowed_packet (64 MiB) rather than 1 MiB and 65,536 tokens, which
// rejected a default mysqldump line (up to 1 MB of small rows) and ORM bulk
// inserts. A token takes about 48 bytes, so 4M tokens bound a statement's
// token slice near 200 MB.
const (
	maxSQLInputBytes = 64 << 20
	maxSQLTokens     = 4 << 20
)

// Lexer tokenizes SQL input
type Lexer struct {
	input   string
	pos     int
	readPos int
	ch      byte
	line    int
	column  int
	// inExecComment is set inside a MySQL executable comment
	// (/*!40101 ... */), whose content is lexed as SQL.
	inExecComment bool
	// versionNoSpace counts executable comments whose version is not
	// followed by whitespace (MySQL's warning 4164).
	versionNoSpace int
	tokStart       int // offset of the token being read
	// noBackslashEscapes reads a backslash in a string literal as itself
	// (sql_mode NO_BACKSLASH_ESCAPES).
	noBackslashEscapes bool
}

// NewLexer creates a new lexer for the given input
func NewLexer(input string) *Lexer {
	l := &Lexer{
		input:  input,
		line:   1,
		column: 0,
	}
	l.readChar()
	return l
}

// readChar advances to the next character
func (l *Lexer) readChar() {
	if l.readPos >= len(l.input) {
		l.ch = 0
	} else {
		l.ch = l.input[l.readPos]
	}
	l.pos = l.readPos
	l.readPos++
	l.column++
	if l.ch == '\n' {
		l.line++
		l.column = 0
	}
}

// peekChar returns the next character without advancing
func (l *Lexer) peekChar() byte {
	if l.readPos >= len(l.input) {
		return 0
	}
	return l.input[l.readPos]
}

func (l *Lexer) skipWhitespaceAndComments() bool {
	for {
		for l.ch == ' ' || l.ch == '\t' || l.ch == '\n' || l.ch == '\r' {
			l.readChar()
		}
		if l.ch == '-' && IsDashComment(l.input, l.pos) {
			for l.ch != '\n' && l.ch != 0 {
				l.readChar()
			}
			continue
		}
		if l.ch == '#' {
			// MySQL's other line comment (Kimai's migrations run
			// "#prevent empty warning" as a statement of its own).
			for l.ch != '\n' && l.ch != 0 {
				l.readChar()
			}
			continue
		}
		if l.inExecComment && l.ch == '*' && l.peekChar() == '/' {
			l.readChar() // skip *
			l.readChar() // skip /
			l.inExecComment = false
			continue
		}
		if l.ch == '/' && l.peekChar() == '*' && !l.inExecComment &&
			l.readPos+1 < len(l.input) && l.input[l.readPos+1] == '!' {
			// MySQL executable comment: /*!NNNNN stmt */ runs stmt on a
			// server of version NNNNN or later, which mysqldump uses for
			// its SET and ALTER TABLE ... DISABLE KEYS lines; /*! stmt */
			// runs it on any. The content is lexed as SQL, unless the
			// version is past MySQLVersionID: then it is a comment.
			l.readChar() // skip /
			l.readChar() // skip *
			l.readChar() // skip !
			if version, ok := versionCommentNumber(l.input[l.pos:]); ok {
				if !versionCommentSpaced(l.input[l.pos:]) {
					l.versionNoSpace++
				}
				for i := 0; i < 5; i++ {
					l.readChar()
				}
				if version > MySQLVersionID {
					if !l.skipBlockCommentBody() {
						return false
					}
					continue
				}
			}
			l.inExecComment = true
			continue
		}
		if l.ch == '/' && l.peekChar() == '*' {
			l.readChar() // skip /
			l.readChar() // skip *
			if !l.skipBlockCommentBody() {
				return false
			}
			continue
		}
		return true
	}
}

// skipBlockCommentBody skips a block comment's text and its closing */;
// false when the input ends first.
func (l *Lexer) skipBlockCommentBody() bool {
	for {
		if l.ch == 0 {
			return false
		}
		if l.ch == '*' && l.peekChar() == '/' {
			l.readChar() // skip *
			l.readChar() // skip /
			return true
		}
		l.readChar()
	}
}

// MySQLVersionID is the server version an executable comment's version
// is compared with (MYSQL_VERSION_ID of catalog.MySQLServerVersion).
const MySQLVersionID = 80406

// versionCommentNumber reads the version of an executable comment from
// the text after its /*!: exactly five digits, as MySQL reads them
// (/*!800001 is version 80000 followed by 1).
func versionCommentNumber(s string) (int, bool) {
	if len(s) < 5 {
		return 0, false
	}
	v := 0
	for i := 0; i < 5; i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		v = v*10 + int(s[i]-'0')
	}
	return v, true
}

// versionCommentSpaced reports whether whitespace follows the five
// version digits at the start of s; MySQL warns (4164) when it does not.
func versionCommentSpaced(s string) bool {
	if len(s) <= 5 {
		return false
	}
	switch s[5] {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	}
	return false
}

// VersionCommentNoSpace is MySQL's warning 4164, raised once for each
// executable comment whose version number is followed by something other
// than whitespace (VersionCommentWarnings).
// ValuesFunctionDeprecated and ValuesFunctionNoReplacement are MySQL's
// warnings 1287 and 1681 for a VALUES(col) call: one per call, in ON
// DUPLICATE KEY UPDATE (1287, naming the row alias that replaces it) and
// elsewhere (1681, where it is NULL).
var (
	ValuesFunctionDeprecated    = errors.New("'VALUES function' is deprecated and will be removed in a future release. Please use an alias (INSERT INTO ... VALUES (...) AS alias) and replace VALUES(col) in the ON DUPLICATE KEY UPDATE clause with alias.col instead") //nolint:staticcheck // MySQL's message (1287)
	ValuesFunctionNoReplacement = errors.New("'VALUES function' is deprecated and will be removed in a future release.")                                                                                                                                                  //nolint:staticcheck // MySQL's message (1681)
)

var VersionCommentNoSpace = errors.New("Immediately starting the version comment after the version number is deprecated and may change behavior in a future release. Please insert a white-space character after the version number.") //nolint:staticcheck // MySQL's message (4164)

// VersionCommentWarnings counts the executable comments of sql whose
// version is not followed by whitespace: the 4164 warnings MySQL raises
// while reading the statement.
func VersionCommentWarnings(sql string) int {
	if !strings.Contains(sql, "/*!") || len(sql) > maxSQLInputBytes {
		return 0
	}
	l := NewLexer(sql)
	for {
		tok := l.NextToken()
		if tok.Type == TokenEOF || tok.Type == TokenIllegal {
			return l.versionNoSpace
		}
	}
}

// NoCacheDeprecated is MySQL's warning 1681 for the SQL_NO_CACHE select
// modifier.
var NoCacheDeprecated = errors.New("'SQL_NO_CACHE' is deprecated and will be removed in a future release.") //nolint:staticcheck // MySQL's message (1681)

// NoCacheModifiers counts the SQL_NO_CACHE select modifiers of sql (an
// unquoted SQL_NO_CACHE after SELECT, DISTINCT, ALL or another modifier
// and not before ',' or FROM, as skipSelectModifiers reads them): MySQL
// warns once for each.
func NoCacheModifiers(sql string) int {
	if len(sql) > maxSQLInputBytes || !strings.Contains(strings.ToUpper(sql), "SQL_NO_CACHE") {
		return 0
	}
	toks, err := Tokenize(sql)
	if err != nil {
		return 0
	}
	n := 0
	for i := 1; i+1 < len(toks); i++ {
		t := toks[i]
		if t.Type != TokenIdentifier || t.Quoted || !strings.EqualFold(t.Literal, "SQL_NO_CACHE") {
			continue
		}
		if next := toks[i+1].Type; next == TokenComma || next == TokenFrom {
			continue
		}
		for j := i - 1; j >= 0; j-- {
			prev := toks[j]
			if prev.Type == TokenSelect {
				n++
				break
			}
			if prev.Type == TokenDistinct || prev.Type == TokenAll || (prev.Type == TokenIdentifier && !prev.Quoted && selectModifierWord(prev.Literal)) {
				continue
			}
			break
		}
	}
	return n
}

func selectModifierWord(w string) bool {
	switch strings.ToUpper(w) {
	case "SQL_CALC_FOUND_ROWS", "SQL_NO_CACHE", "SQL_CACHE", "HIGH_PRIORITY", "STRAIGHT_JOIN",
		"SQL_SMALL_RESULT", "SQL_BIG_RESULT", "SQL_BUFFER_RESULT", "DISTINCTROW":
		return true
	}
	return false
}

// NextToken returns the next token from the input, with its offsets.
func (l *Lexer) NextToken() Token {
	tok := l.nextToken()
	tok.Pos, tok.End = l.tokStart, l.pos
	if l.ch == 0 {
		tok.End = len(l.input)
	}
	return tok
}

func (l *Lexer) nextToken() Token {
	var tok Token
	if !l.skipWhitespaceAndComments() {
		return Token{Type: TokenIllegal, Literal: "unterminated block comment", Line: l.line, Column: l.column}
	}
	l.tokStart = l.pos

	tok.Line = l.line
	tok.Column = l.column

	switch l.ch {
	case '=':
		if l.peekChar() == '>' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenFatArrow, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else {
			tok = newToken(TokenEq, l.ch, l.line, l.column)
			l.readChar()
		}
	case ':':
		if l.peekChar() == '=' {
			l.readChar()
			tok = Token{Type: TokenAssign, Literal: ":=", Line: l.line, Column: l.column - 1}
			l.readChar()
		} else {
			tok = newToken(TokenColon, l.ch, l.line, l.column)
			l.readChar()
		}
	case '!':
		if l.peekChar() == '=' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenNeq, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else {
			tok = newToken(TokenBang, l.ch, l.line, l.column)
			l.readChar()
		}
	case '<':
		if l.peekChar() == '=' {
			ch := l.ch
			l.readChar() // now at '='
			if l.peekChar() == '>' {
				// NULL-safe equality <=>
				eq := l.ch
				l.readChar() // now at '>'
				literal := string(ch) + string(eq) + string(l.ch)
				tok = Token{Type: TokenNullSafeEq, Literal: literal, Line: l.line, Column: l.column - 2}
				l.readChar()
			} else {
				literal := string(ch) + string(l.ch)
				tok = Token{Type: TokenLte, Literal: literal, Line: l.line, Column: l.column - 1}
				l.readChar()
			}
		} else if l.peekChar() == '>' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenNeq, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else if l.peekChar() == '<' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenShiftLeft, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else {
			tok = newToken(TokenLt, l.ch, l.line, l.column)
			l.readChar()
		}
	case '>':
		if l.peekChar() == '=' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenGte, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else if l.peekChar() == '>' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenShiftRight, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else {
			tok = newToken(TokenGt, l.ch, l.line, l.column)
			l.readChar()
		}
	case '-':
		if l.peekChar() == '>' {
			// JSON operator -> or ->>
			ch := l.ch
			l.readChar()
			if l.peekChar() == '>' {
				// JSON operator ->>
				ch2 := l.ch
				l.readChar()
				literal := string(ch) + string(ch2) + string(l.ch)
				tok = Token{Type: TokenArrow2, Literal: literal, Line: l.line, Column: l.column - 2}
				l.readChar()
			} else {
				literal := string(ch) + string(l.ch)
				tok = Token{Type: TokenArrow, Literal: literal, Line: l.line, Column: l.column - 1}
				l.readChar()
			}
		} else {
			tok = newToken(TokenMinus, l.ch, l.line, l.column)
			l.readChar()
		}
	case '@':
		if l.peekChar() == '>' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenContains, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else if pk := l.peekChar(); pk == '@' || isLetter(pk) || pk == '_' {
			// System (@@name) or user (@name) variable, kept as an identifier
			// whose literal includes the @ prefix; resolved during evaluation.
			startCol := l.column
			pos := l.pos
			l.readChar() // consume first '@'
			system := l.ch == '@'
			if system {
				l.readChar() // consume second '@'
			}
			// A system variable may carry a scope: @@session.sql_mode.
			for isLetter(l.ch) || isDigit(l.ch) || l.ch == '_' ||
				(system && l.ch == '.' && isLetter(l.peekChar())) {
				l.readChar()
			}
			literal := l.input[pos:l.pos]
			if system && (l.ch == '`' || (l.ch == '.' && l.peekChar() == '`' && systemVariableScope(literal[2:]))) {
				// A quoted name, as MySQL accepts and connectors write it:
				// @@`version_comment`, @@GLOBAL.`innodb_page_size`.
				if l.ch == '.' {
					literal += "."
					l.readChar()
				}
				name, ok := l.readBacktickString()
				if !ok {
					tok = Token{Type: TokenIllegal, Literal: l.input[pos:l.pos], Line: l.line, Column: startCol}
					break
				}
				literal += name
			}
			tok = Token{Type: TokenIdentifier, Literal: literal, Line: l.line, Column: startCol}
		} else if pk == '`' || pk == '\'' || pk == '"' {
			// The @ of user@host in DEFINER = `user`@`host`.
			tok = Token{Type: TokenIdentifier, Literal: "@", Line: l.line, Column: l.column}
			l.readChar()
		} else {
			tok = newToken(TokenIllegal, l.ch, l.line, l.column)
			l.readChar()
		}
	case '+':
		tok = newToken(TokenPlus, l.ch, l.line, l.column)
		l.readChar()
	case '*':
		tok = newToken(TokenStar, l.ch, l.line, l.column)
		l.readChar()
	case '/':
		tok = newToken(TokenSlash, l.ch, l.line, l.column)
		l.readChar()
	case '%':
		tok = newToken(TokenPercent, l.ch, l.line, l.column)
		l.readChar()
	case '&':
		if l.peekChar() == '&' {
			// a && b is MySQL's synonym of AND.
			tok = Token{Type: TokenAnd, Literal: "&&", Line: l.line, Column: l.column}
			l.readChar()
			l.readChar()
			break
		}
		tok = newToken(TokenBitAnd, l.ch, l.line, l.column)
		l.readChar()
	case '^':
		tok = newToken(TokenBitXor, l.ch, l.line, l.column)
		l.readChar()
	case '~':
		tok = newToken(TokenBitNot, l.ch, l.line, l.column)
		l.readChar()
	case '|':
		if l.peekChar() == '|' {
			ch := l.ch
			l.readChar()
			literal := string(ch) + string(l.ch)
			tok = Token{Type: TokenConcat, Literal: literal, Line: l.line, Column: l.column - 1}
			l.readChar()
		} else {
			tok = newToken(TokenBitOr, l.ch, l.line, l.column)
			l.readChar()
		}
	case '(':
		tok = newToken(TokenLParen, l.ch, l.line, l.column)
		l.readChar()
	case ')':
		tok = newToken(TokenRParen, l.ch, l.line, l.column)
		l.readChar()
	case '[':
		tok = newToken(TokenLBracket, l.ch, l.line, l.column)
		l.readChar()
	case ']':
		tok = newToken(TokenRBracket, l.ch, l.line, l.column)
		l.readChar()
	case ',':
		tok = newToken(TokenComma, l.ch, l.line, l.column)
		l.readChar()
	case ';':
		tok = newToken(TokenSemicolon, l.ch, l.line, l.column)
		l.readChar()
	case '.':
		if isDigit(l.peekChar()) {
			// Leading-dot numeric literal (MySQL grammar): ".5" == 0.5.
			// readNumber already consumes the dot and following digits.
			tok.Type = TokenNumber
			tok.Literal = l.readNumber()
			tok.Line = l.line
			tok.Column = l.column - len(tok.Literal) + 1
			return tok
		}
		tok = newToken(TokenDot, l.ch, l.line, l.column)
		l.readChar()
	case '?':
		tok = newToken(TokenQuestion, l.ch, l.line, l.column)
		l.readChar()
	case '\'':
		startLine, startCol := l.line, l.column
		lit, ok := l.readString('\'')
		if !ok {
			return Token{Type: TokenIllegal, Literal: "unterminated string literal", Line: startLine, Column: startCol}
		}
		tok.Type = TokenString
		tok.Literal = lit
		tok.Line = l.line
		tok.Column = l.column
	case '"':
		startLine, startCol := l.line, l.column
		lit, ok := l.readString('"')
		if !ok {
			return Token{Type: TokenIllegal, Literal: "unterminated string literal", Line: startLine, Column: startCol}
		}
		tok.Type = TokenIdentifier
		tok.Quoted = true
		tok.DoubleQuoted = true
		tok.Literal = lit
		tok.Line = l.line
		tok.Column = l.column
	case '`':
		startLine, startCol := l.line, l.column
		lit, ok := l.readBacktickString()
		if !ok {
			return Token{Type: TokenIllegal, Literal: "unterminated quoted identifier", Line: startLine, Column: startCol}
		}
		tok.Type = TokenIdentifier
		tok.Quoted = true
		tok.Literal = lit
		tok.Line = l.line
		tok.Column = l.column
	case 0:
		if l.pos < len(l.input) {
			// A literal NUL byte inside the input, not end-of-input. Reject it
			// rather than silently truncating the remainder of the statement
			// (MySQL and SQLite reject NUL bytes in statement text as well).
			tok = Token{Type: TokenIllegal, Literal: "NUL byte in SQL input", Line: l.line, Column: l.column}
			l.readChar()
		} else {
			tok.Literal = ""
			tok.Type = TokenEOF
			tok.Line = l.line
			tok.Column = l.column
		}
	default:
		// x'4142' / X'4142' and b'0101' (MySQL hexadecimal and bit-value
		// literals): a string of those bytes. MySQL Connector/J sends BLOB
		// parameters of client-side prepared statements as x'...'.
		if (l.ch == 'n' || l.ch == 'N') && l.peekChar() == '\'' {
			// N'text': a national character string, which is utf8 text
			// here (.NET and Hibernate clients send nationalized values so).
			l.readChar()
			return l.NextToken()
		}
		if (l.ch == 'x' || l.ch == 'X' || l.ch == 'b' || l.ch == 'B') && l.peekChar() == '\'' {
			bit := l.ch == 'b' || l.ch == 'B'
			if lit, ok := l.readBinaryLiteral(); ok {
				return Token{Type: TokenString, Literal: lit, Line: l.line, Column: l.column, Hex: true, Bit: bit}
			}
		}
		if isLetter(l.ch) {
			literal := l.readIdentifier()
			if len(literal) > 1 && literal[0] == '$' && strings.IndexByte(literal[1:], '$') >= 0 {
				// MySQL 8.1+ / 8.4 rejects unquoted identifiers starting with '$'
				// that contain another '$' (e.g. $a$, $$) with a syntax error (1064).
				return Token{
					Type:    TokenIllegal,
					Literal: literal,
					Line:    l.line,
					Column:  l.column - len(literal) + 1,
				}
			}
			if literal[0] == '_' && isCharsetIntroducer(literal[1:]) && l.introducesLiteral() {
				// _utf8mb4'text', _binary 'x', _latin1 0x41: the character
				// set introducer is dropped (mysqldump writes them in
				// generated column and view definitions and binary data).
				// The string keeps it for MySQL's canonical view text.
				start := l.tokStart
				next := l.NextToken()
				// The item text keeps the introducer: _binary X'41' + 1 is
				// named as written, as MySQL names it.
				defer func() { l.tokStart = start }()
				if next.Type == TokenNumber && len(next.Literal) > 2 && next.Literal[0] == '0' && next.Literal[1]|0x20 == 'x' {
					// _utf8mb4 0xC3A7: the hex number form as a string.
					digits := next.Literal[2:]
					if len(digits)%2 != 0 {
						digits = "0" + digits
					}
					if b, err := hex.DecodeString(digits); err == nil {
						next.Type, next.Literal, next.Hex = TokenString, string(b), true
					}
				}
				if next.Type == TokenString {
					next.Introducer = literal
					if next.Hex {
						// _utf8mb4 0xC3A7 is the text 'ç', not a binary
						// string: its bytes read in the introduced
						// character set. _binary X'31' is a binary string,
						// no hex literal: + 1 is 2, | 0 reads it as text and
						// ~ inverts its bytes, as in MySQL.
						if strings.EqualFold(literal, "_binary") {
							next.Hex, next.Bit = false, false
						} else if text, ok := introducedHexText(literal[1:], next.Literal); ok {
							next.Literal, next.Hex = text, false
						}
					}
				}
				return next
			}
			tok.Type = LookupKeyword(literal)
			if tok.Type != TokenIdentifier && l.ch == '.' {
				// A word right before a period qualifies a name, even a
				// reserved one: MySQL reads `case.id` (EspoCRM's case
				// table) as a column of case, while `case .id` is an error.
				if pk := l.peekChar(); isLetter(pk) || pk == '_' || pk == '`' {
					tok.Type = TokenIdentifier
				}
			}
			tok.Literal = literal
			tok.Line = l.line
			tok.Column = l.column - len(literal) + 1
			return tok
		} else if isDigit(l.ch) {
			if lit, ok := l.readZeroBLiteral(); ok {
				return Token{Type: TokenString, Literal: lit, Line: l.line, Column: l.column, Hex: true, Bit: true}
			}
			tok.Type = TokenNumber
			tok.Literal = l.readNumber()
			tok.Line = l.line
			tok.Column = l.column - len(tok.Literal) + 1
			return tok
		} else {
			tok = newToken(TokenIllegal, l.ch, l.line, l.column)
			l.readChar()
		}
	}

	return tok
}

// readIdentifier reads an identifier (letters, digits, underscores)
func (l *Lexer) readIdentifier() string {
	pos := l.pos
	for isLetter(l.ch) || isDigit(l.ch) || l.ch == '_' {
		l.readChar()
	}
	return l.input[pos:l.pos]
}

// readNumber reads a number (integer or float)
func (l *Lexer) readNumber() string {
	pos := l.pos
	// Hex literal (MySQL/SQLite): 0x / 0X followed by hex digits. Read it as a
	// single token so `0xFF` is not split into number `0` + identifier `xFF`
	// (which silently evaluated to 0 in projection position).
	if l.ch == '0' && (l.peekChar() == 'x' || l.peekChar() == 'X') {
		l.readChar() // '0'
		l.readChar() // 'x'
		for isHexDigit(l.ch) {
			l.readChar()
		}
		return l.input[pos:l.pos]
	}
	for isDigit(l.ch) {
		l.readChar()
	}
	if l.ch == '.' && isDigit(l.peekChar()) {
		l.readChar()
		for isDigit(l.ch) {
			l.readChar()
		}
	}
	// Trailing-dot form (MySQL): "1." == 1.0. Reached only when the fractional
	// branch above did not already consume the dot (its guard requires a digit
	// after the dot).
	if l.ch == '.' {
		l.readChar()
	}
	// Scientific notation — only when a digit (optionally sign-prefixed)
	// actually follows the e/E; otherwise the e/E belongs to the following
	// identifier (MySQL: "SELECT 1exp" is 1 with alias exp, not invalid "1e").
	if l.looksLikeExponent() {
		l.readChar()
		if l.ch == '+' || l.ch == '-' {
			l.readChar()
		}
		for isDigit(l.ch) {
			l.readChar()
		}
	}
	return l.input[pos:l.pos]
}

// looksLikeExponent reports whether an exponent — e/E followed by an optional
// sign and at least one digit — starts at the current character. MySQL only
// forms an exponent in that case; otherwise the e/E belongs to the following
// identifier.
func (l *Lexer) looksLikeExponent() bool {
	if l.ch != 'e' && l.ch != 'E' {
		return false
	}
	i := l.readPos // index of the character after e/E
	if i < len(l.input) && (l.input[i] == '+' || l.input[i] == '-') {
		i++
	}
	return i < len(l.input) && isDigit(l.input[i])
}

// readString reads a string literal
func (l *Lexer) readString(quote byte) (string, bool) {
	l.readChar() // consume opening quote
	var result strings.Builder
	// A NUL byte inside the literal is part of it (PHP sends binary UUIDs
	// unescaped: OpenEMR's `uuid = '<16 NULs>'`); only the input's end
	// ends the loop.
	for l.pos < len(l.input) {
		if l.ch == quote {
			// Check for SQL-standard escaped quote ('' or "")
			if l.peekChar() == quote {
				result.WriteByte(quote)
				l.readChar() // consume first quote
				l.readChar() // consume second quote
				continue
			}
			// End of string
			break
		}
		if l.ch == '\\' && !l.noBackslashEscapes {
			// Backslash escaping (MySQL-style)
			l.readChar()
			switch l.ch {
			case 'n':
				result.WriteByte('\n')
			case 't':
				result.WriteByte('\t')
			case 'r':
				result.WriteByte('\r')
			case '0':
				result.WriteByte(0)
			case 'b':
				result.WriteByte('\b')
			case 'Z':
				result.WriteByte(0x1a)
			case '%', '_':
				// MySQL keeps \% and \_ as two characters, so LIKE (whose
				// default escape is \) matches a literal % or _; elsewhere
				// they read as \% and \_.
				result.WriteByte('\\')
				result.WriteByte(l.ch)
			default:
				result.WriteByte(l.ch)
			}
			l.readChar()
			continue
		}
		result.WriteByte(l.ch)
		l.readChar()
	}
	if l.pos >= len(l.input) {
		return result.String(), false
	}
	l.readChar() // consume closing quote
	return result.String(), true
}

// systemVariableScope reports whether s is a scope a system variable name
// may follow (@@global.x).
func systemVariableScope(s string) bool {
	switch strings.ToLower(s) {
	case "global", "session", "local", "persist", "persist_only":
		return true
	}
	return false
}

// readBacktickString reads a backtick-quoted identifier.
// It reports ok=false when the input ends before the closing backtick so the
// caller can reject the token (matching the unterminated ' and " handling)
// instead of silently swallowing the rest of the input into one identifier.
// MySQL-style doubled backtick escapes are supported: two consecutive
// backtick characters inside the identifier denote one literal backtick.
func (l *Lexer) readBacktickString() (string, bool) {
	l.readChar() // consume opening backtick
	pos := l.pos
	hasEscape := false
	for {
		if l.ch == 0 {
			return l.input[pos:l.pos], false
		}
		if l.ch == '`' {
			if l.peekChar() == '`' {
				// Doubled backtick: one literal backtick inside the identifier.
				hasEscape = true
				l.readChar() // consume first of the pair
				l.readChar() // consume second of the pair
				continue
			}
			break // single backtick: closing delimiter
		}
		l.readChar()
	}
	str := l.input[pos:l.pos]
	l.readChar() // consume closing backtick
	if !hasEscape {
		return str, true
	}
	return strings.ReplaceAll(str, "``", "`"), true
}

// isCharsetIntroducer reports whether name (after its leading _) is a
// character set usable as a MySQL string introducer.
func isCharsetIntroducer(name string) bool {
	name = strings.ToLower(name)
	return name == "utf8" || charset.Known(name)
}

// introducedHexText is the text a hexadecimal or bit-value literal
// introduced by a character set stands for: its bytes decoded from the
// set (utf8mb4's are UTF-8 already). Binary and the wide sets (ucs2,
// utf16, utf32) keep the literal binary.
func introducedHexText(name, bytes string) (string, bool) {
	name = strings.ToLower(name)
	if name == "binary" || !charset.ClientAllowed(name) {
		return "", false
	}
	if c := charset.Lookup(name); c != nil {
		return c.Decode(bytes), true
	}
	return bytes, true
}

// introducesLiteral reports whether a string or hexadecimal literal comes
// next, after optional spaces; the spaces are skipped when it does.
func (l *Lexer) introducesLiteral() bool {
	i := l.pos
	for i < len(l.input) && (l.input[i] == ' ' || l.input[i] == '\t') {
		i++
	}
	if i >= len(l.input) {
		return false
	}
	switch c := l.input[i]; {
	case c == '\'' || c == '"':
	case (c == 'x' || c == 'X' || c == 'b' || c == 'B') && i+1 < len(l.input) && l.input[i+1] == '\'':
	case c == '0' && i+1 < len(l.input) && (l.input[i+1] == 'x' || l.input[i+1] == 'b'):
	default:
		return false
	}
	for l.pos < i {
		l.readChar()
	}
	return true
}

// isLetter reports whether ch can start an unquoted identifier: ASCII
// letters, '_', '$' and every byte of a multi-byte UTF-8 character, as
// MySQL permits [a-zA-Z_$] and U+0080 and above (`c$x`, `tü`).
func isLetter(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == '$' || ch >= 0x80
}

// isDigit checks if a character is a digit (ASCII fast path)
func isDigit(ch byte) bool {
	return ch >= '0' && ch <= '9'
}

// isHexDigit checks if a character is a hexadecimal digit.
func isHexDigit(ch byte) bool {
	return (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f') || (ch >= 'A' && ch <= 'F')
}

// singleByteStrings avoids allocations for single-byte token literals
var singleByteStrings [256]string

func init() {
	for i := 0; i < 256; i++ {
		singleByteStrings[i] = string([]byte{byte(i)})
	}
}

// newToken creates a new token
func newToken(tokenType TokenType, ch byte, line, column int) Token {
	return Token{
		Type:    tokenType,
		Literal: singleByteStrings[ch],
		Line:    line,
		Column:  column,
	}
}

// Tokenize tokenizes the entire input and returns all tokens
func Tokenize(input string) ([]Token, error) {
	return tokenize(input, false)
}

// tokenize is Tokenize; noBackslashEscapes reads backslashes in string
// literals as themselves (sql_mode NO_BACKSLASH_ESCAPES).
func tokenize(input string, noBackslashEscapes bool) ([]Token, error) {
	if len(input) > maxSQLInputBytes {
		return nil, fmt.Errorf("SQL input exceeds maximum size (%d bytes)", maxSQLInputBytes)
	}
	l := NewLexer(input)
	l.noBackslashEscapes = noBackslashEscapes
	tokens := make([]Token, 0, min(len(input)/4+10, 1<<16))

	for {
		tok := l.NextToken()
		tokens = append(tokens, tok)
		if len(tokens) > maxSQLTokens {
			return nil, fmt.Errorf("SQL token count exceeds maximum (%d)", maxSQLTokens)
		}
		if tok.Type == TokenEOF {
			break
		}
		if tok.Type == TokenIllegal {
			return nil, syntaxErrorAt(fmt.Errorf("illegal token at line %d, column %d: %s", tok.Line, tok.Column, tok.Literal), input, tok)
		}
	}

	return tokens, nil
}

// readZeroBLiteral reads MySQL's 0b101 bit-value literal (lower-case b,
// binary digits, nothing of a name after them: 0b12 and 0B1 are names);
// ok is false, nothing consumed, otherwise.
func (l *Lexer) readZeroBLiteral() (string, bool) {
	if l.ch != '0' || l.peekChar() != 'b' {
		return "", false
	}
	j := l.pos + 2
	for j < len(l.input) && (l.input[j] == '0' || l.input[j] == '1') {
		j++
	}
	if j == l.pos+2 || (j < len(l.input) && (isLetter(l.input[j]) || isDigit(l.input[j]))) {
		return "", false
	}
	digits := l.input[l.pos+2 : j]
	for len(digits)%8 != 0 {
		digits = "0" + digits
	}
	var out []byte
	for i := 0; i < len(digits); i += 8 {
		v, _ := strconv.ParseUint(digits[i:i+8], 2, 8)
		out = append(out, byte(v))
	}
	for l.pos < j {
		l.readChar()
	}
	return string(out), true
}

// readBinaryLiteral reads x'hex' or b'bits' at the current position and
// returns the bytes it denotes; ok is false (nothing consumed) when the
// digits are not valid, so x'..' is then lexed as before.
func (l *Lexer) readBinaryLiteral() (string, bool) {
	kind := l.ch | 0x20 // lower case
	end := strings.IndexByte(l.input[l.pos+2:], '\'')
	if end < 0 {
		return "", false
	}
	digits := l.input[l.pos+2 : l.pos+2+end]
	var out []byte
	switch kind {
	case 'x':
		if len(digits)%2 != 0 {
			return "", false
		}
		b, err := hex.DecodeString(digits)
		if err != nil {
			return "", false
		}
		out = b
	default: // 'b'
		for _, c := range digits {
			if c != '0' && c != '1' {
				return "", false
			}
		}
		for len(digits)%8 != 0 {
			digits = "0" + digits
		}
		for i := 0; i < len(digits); i += 8 {
			v, _ := strconv.ParseUint(digits[i:i+8], 2, 8)
			out = append(out, byte(v))
		}
	}
	for i := 0; i < end+3; i++ { // x ' digits '
		l.readChar()
	}
	return string(out), true
}
