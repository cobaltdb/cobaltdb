package catalog

import (
	"encoding/json"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// JSONPathSyntaxError is MySQL's 3143 for a JSON path that does not parse,
// with the character position MySQL reports.
type JSONPathSyntaxError struct {
	Pos int
}

func (e *JSONPathSyntaxError) Error() string {
	return fmt.Sprintf("Invalid JSON path expression. The error is around character position %d.", e.Pos)
}

// mysqlJSONPath checks path against MySQL's JSON path grammar, following
// its parser (json_path.cc) so the same paths are refused at the same
// positions, and returns the path without the whitespace MySQL allows
// between legs ('$ .a [ 1 ]'). The grammar: '$', then legs: '.' member
// name (an ECMAScript identifier or a JSON string) or '.*'; '[' index ']'
// where an index is a non-negative integer, 'last', 'last - N', or a
// range 'M to N', or '[*]'; '**' followed by another leg. The engine's
// path parser accepted `$.` (the whole document), `$.a.`, `$**`, `$.a b`
// and `$.a[-1]`, and refused `$ .a`.
func mysqlJSONPath(path string) (string, error) {
	s := &jsonPathScanner{in: path}
	fail := func() (string, error) { return "", &JSONPathSyntaxError{Pos: s.pos} }
	s.skipSpace()
	if s.done() || s.peek() != '$' {
		if !s.done() {
			s.pos++ // MySQL reports the character after the missing '$'
		}
		return fail()
	}
	s.pos++
	var out strings.Builder
	out.WriteByte('$')
	ellipsisLast := false
	for {
		s.skipSpace()
		if s.done() {
			if ellipsisLast {
				return fail() // '**' must be followed by a leg
			}
			return out.String(), nil
		}
		ellipsisLast = false
		switch s.peek() {
		case '.':
			s.pos++
			s.skipSpace()
			if s.done() {
				return fail()
			}
			switch c := s.peek(); {
			case c == '*':
				s.pos++
				out.WriteString(".*")
			case c == '"':
				start := s.pos
				s.pos++
				for !s.done() && s.peek() != '"' {
					if s.peek() == '\\' {
						s.pos++
					}
					s.pos++
				}
				if s.done() {
					return fail()
				}
				s.pos++
				var key string
				if err := json.Unmarshal([]byte(path[start:s.pos]), &key); err != nil {
					return fail()
				}
				out.WriteString(".")
				out.WriteString(path[start:s.pos])
			default:
				start := s.pos
				for !s.done() && !strings.ContainsRune(" \t\n\r.[*", rune(s.peek())) {
					s.pos++
				}
				name := path[start:s.pos]
				if !ecmaScriptIdentifier(name) {
					return fail()
				}
				out.WriteString(".")
				out.WriteString(name)
			}
		case '[':
			s.pos++
			s.skipSpace()
			if s.done() {
				return fail()
			}
			if s.peek() == '*' {
				s.pos++
				if !s.closeBracket() {
					return fail()
				}
				out.WriteString("[*]")
				continue
			}
			first, firstNum, ok := s.arrayIndex()
			if !ok {
				return fail()
			}
			s.skipSpace()
			index := first
			if s.toKeyword() {
				s.skipSpace()
				second, secondNum, ok := s.arrayIndex()
				if !ok {
					return fail()
				}
				if firstNum >= 0 && secondNum >= 0 && firstNum > secondNum {
					return fail() // [1 to 0], reported before what follows
				}
				if !s.closeBracket() {
					return fail()
				}
				index = first + " to " + second
			} else if !s.closeBracket() {
				return fail()
			}
			out.WriteString("[" + index + "]")
		case '*':
			// '**': MySQL takes the two characters before checking them.
			two := path[s.pos:min(s.pos+2, len(path))]
			s.pos = min(s.pos+2, len(path))
			if two != "**" {
				return fail()
			}
			out.WriteString(".**") // the engine's parser reads ** as a member-position segment
			ellipsisLast = true
		default:
			return fail()
		}
	}
}

type jsonPathScanner struct {
	in  string
	pos int
}

func (s *jsonPathScanner) done() bool { return s.pos >= len(s.in) }
func (s *jsonPathScanner) peek() byte { return s.in[s.pos] }

func (s *jsonPathScanner) skipSpace() {
	for !s.done() && strings.IndexByte(" \t\n\r", s.peek()) >= 0 {
		s.pos++
	}
}

// closeBracket consumes the ']' closing an array leg, after spaces. A
// different character is consumed too, as MySQL's parser takes it before
// checking it, so the error is reported after it ('$[1.5]' at 4).
func (s *jsonPathScanner) closeBracket() bool {
	s.skipSpace()
	if s.done() {
		return false
	}
	s.pos++
	return s.in[s.pos-1] == ']'
}

// toKeyword consumes the "to" of a range, which MySQL takes only in
// lower case and when whitespace follows it ('$[1 to]' fails at the 't').
func (s *jsonPathScanner) toKeyword() bool {
	end := s.pos + 2
	if end >= len(s.in) || s.in[s.pos:end] != "to" || strings.IndexByte(" \t\n\r", s.in[end]) < 0 {
		return false
	}
	s.pos = end
	return true
}

// word consumes w when it is next and not followed by a name character.
func (s *jsonPathScanner) word(w string) bool {
	end := s.pos + len(w)
	if end > len(s.in) || !strings.EqualFold(s.in[s.pos:end], w) {
		return false
	}
	if end < len(s.in) {
		r, _ := utf8.DecodeRuneInString(s.in[end:])
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' {
			return false
		}
	}
	s.pos = end
	return true
}

// arrayIndex reads N, last or last - N; num is N for a plain number, else
// -1.
func (s *jsonPathScanner) arrayIndex() (text string, num int, ok bool) {
	if s.word("last") {
		save := s.pos
		s.skipSpace()
		if !s.done() && s.peek() == '-' {
			s.pos++
			s.skipSpace()
			n, ok := s.number()
			if !ok {
				return "", 0, false
			}
			return fmt.Sprintf("last-%d", n), -1, true
		}
		s.pos = save
		return "last", -1, true
	}
	n, ok := s.number()
	if !ok {
		return "", 0, false
	}
	return fmt.Sprint(n), n, true
}

func (s *jsonPathScanner) number() (int, bool) {
	start, n := s.pos, 0
	for !s.done() && s.peek() >= '0' && s.peek() <= '9' {
		if n > 1<<30 {
			return 0, false
		}
		n = n*10 + int(s.peek()-'0')
		s.pos++
	}
	return n, s.pos > start
}

// ecmaScriptIdentifier reports a member name MySQL accepts unquoted: an
// ECMAScript identifier (letters, '$', '_', then also digits and
// combining marks).
func ecmaScriptIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for i, r := range name {
		switch {
		case r == '$' || r == '_' || unicode.IsLetter(r):
		case i > 0 && (unicode.IsDigit(r) || unicode.In(r, unicode.Mn, unicode.Mc, unicode.Pc) || r == '‌' || r == '‍'):
		default:
			return false
		}
	}
	return true
}
