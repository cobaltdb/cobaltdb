package catalog

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// MySQL parses JSON text with RapidJSON and reports a syntax error with
// RapidJSON's reason and the offset where it was found:
//
//	Invalid JSON text in argument 1 to function json_extract: "Invalid value." at position 0.
//
// jsonSyntaxError follows RapidJSON's Reader (kParseDefaultFlags plus
// encoding validation) to find that reason and offset; Go's decoder
// errors ("invalid character 'x' looking for beginning of value") were
// sent instead.

const (
	jsonErrDocumentEmpty      = "The document is empty."
	jsonErrRootNotSingular    = "The document root must not be followed by other values."
	jsonErrValueInvalid       = "Invalid value."
	jsonErrObjectMissName     = "Missing a name for object member."
	jsonErrObjectMissColon    = "Missing a colon after a name of object member."
	jsonErrObjectMissComma    = "Missing a comma or '}' after an object member."
	jsonErrArrayMissComma     = "Missing a comma or ']' after an array element."
	jsonErrUnicodeEscapeHex   = "Incorrect hex digit after \\u escape in string."
	jsonErrSurrogateInvalid   = "The surrogate pair in string is invalid."
	jsonErrEscapeInvalid      = "Invalid escape character in string."
	jsonErrMissQuotationMark  = "Missing a closing quotation mark in string."
	jsonErrInvalidEncoding    = "Invalid encoding in string."
	jsonErrNumberTooBig       = "Number too big to be stored in double."
	jsonErrNumberMissFraction = "Miss fraction part in number."
	jsonErrNumberMissExponent = "Miss exponent in number."
)

type jsonSyntaxScanner struct {
	s      string
	pos    int
	reason string
	at     int
}

// fail records the first error; it returns false so callers can return it.
func (p *jsonSyntaxScanner) fail(reason string, at int) bool {
	if p.reason == "" {
		p.reason, p.at = reason, at
	}
	return false
}

func (p *jsonSyntaxScanner) peek() byte {
	if p.pos < len(p.s) {
		return p.s[p.pos]
	}
	return 0
}

func (p *jsonSyntaxScanner) consume(c byte) bool {
	if p.pos < len(p.s) && p.s[p.pos] == c {
		p.pos++
		return true
	}
	return false
}

func (p *jsonSyntaxScanner) skipSpace() {
	for p.pos < len(p.s) {
		switch p.s[p.pos] {
		case ' ', '\n', '\r', '\t':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonSyntaxScanner) value(depth int) bool {
	if depth > 10000 {
		return p.fail(jsonErrValueInvalid, p.pos) // far past MySQL's depth limit
	}
	switch p.peek() {
	case 'n':
		return p.literal("null")
	case 't':
		return p.literal("true")
	case 'f':
		return p.literal("false")
	case '"':
		return p.str()
	case '{':
		return p.object(depth)
	case '[':
		return p.array(depth)
	default:
		return p.number()
	}
}

// literal is RapidJSON's ParseNull/True/False: the first character is
// taken, each following one consumed while it matches, and the error is
// at the first one that does not.
func (p *jsonSyntaxScanner) literal(word string) bool {
	p.pos++
	for i := 1; i < len(word); i++ {
		if !p.consume(word[i]) {
			return p.fail(jsonErrValueInvalid, p.pos)
		}
	}
	return true
}

func isJSONDigit(c byte) bool { return c >= '0' && c <= '9' }

func (p *jsonSyntaxScanner) number() bool {
	start := p.pos
	p.consume('-')
	switch {
	case p.consume('0'):
	case p.peek() >= '1' && p.peek() <= '9':
		for isJSONDigit(p.peek()) {
			p.pos++
		}
	default:
		return p.fail(jsonErrValueInvalid, p.pos)
	}
	fracDigits := 0
	if p.consume('.') {
		if !isJSONDigit(p.peek()) {
			return p.fail(jsonErrNumberMissFraction, p.pos)
		}
		for isJSONDigit(p.peek()) {
			p.pos++
			fracDigits++
		}
	}
	if p.consume('e') || p.consume('E') {
		minus := false
		if p.consume('+') {
		} else if p.consume('-') {
			minus = true
		}
		if !isJSONDigit(p.peek()) {
			return p.fail(jsonErrNumberMissExponent, p.pos)
		}
		exp := int(p.s[p.pos] - '0')
		p.pos++
		for isJSONDigit(p.peek()) {
			exp = exp*10 + int(p.s[p.pos]-'0')
			p.pos++
			if !minus && exp > 308+fracDigits {
				return p.fail(jsonErrNumberTooBig, start)
			}
			if exp > 1<<20 {
				exp = 1 << 20 // a long negative exponent: the value is 0
			}
		}
	}
	if f, _ := strconv.ParseFloat(p.s[start:p.pos], 64); math.IsInf(f, 0) {
		return p.fail(jsonErrNumberTooBig, start)
	}
	return true
}

func (p *jsonSyntaxScanner) hex4(escape int) (rune, bool) {
	var r rune
	for i := 0; i < 4; i++ {
		c := p.peek()
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		default:
			return 0, p.fail(jsonErrUnicodeEscapeHex, escape)
		}
		r = r<<4 | rune(d)
		p.pos++
	}
	return r, true
}

func (p *jsonSyntaxScanner) str() bool {
	p.pos++ // the opening quote
	for {
		c := p.peek()
		switch {
		case p.pos >= len(p.s):
			return p.fail(jsonErrMissQuotationMark, p.pos)
		case c == '\\':
			escape := p.pos
			p.pos++
			e := p.peek()
			switch {
			case p.pos < len(p.s) && strings.IndexByte(`"\/bfnrt`, e) >= 0:
				p.pos++
			case e == 'u':
				p.pos++
				r, ok := p.hex4(escape)
				if !ok {
					return false
				}
				if r >= 0xD800 && r <= 0xDBFF {
					if !p.consume('\\') || !p.consume('u') {
						return p.fail(jsonErrSurrogateInvalid, escape)
					}
					r2, ok := p.hex4(escape)
					if !ok {
						return false
					}
					if r2 < 0xDC00 || r2 > 0xDFFF {
						return p.fail(jsonErrSurrogateInvalid, escape)
					}
				}
			default:
				return p.fail(jsonErrEscapeInvalid, escape)
			}
		case c == '"':
			p.pos++
			return true
		case c < 0x20:
			if c == 0 {
				return p.fail(jsonErrMissQuotationMark, p.pos)
			}
			return p.fail(jsonErrInvalidEncoding, p.pos)
		case c < utf8.RuneSelf:
			p.pos++
		default:
			r, size := utf8.DecodeRuneInString(p.s[p.pos:])
			if r == utf8.RuneError && size <= 1 {
				return p.fail(jsonErrInvalidEncoding, p.pos)
			}
			p.pos += size
		}
	}
}

func (p *jsonSyntaxScanner) object(depth int) bool {
	p.pos++ // '{'
	p.skipSpace()
	if p.consume('}') {
		return true
	}
	for {
		if p.peek() != '"' {
			return p.fail(jsonErrObjectMissName, p.pos)
		}
		if !p.str() {
			return false
		}
		p.skipSpace()
		if !p.consume(':') {
			return p.fail(jsonErrObjectMissColon, p.pos)
		}
		p.skipSpace()
		if !p.value(depth + 1) {
			return false
		}
		p.skipSpace()
		switch {
		case p.consume(','):
			p.skipSpace()
		case p.consume('}'):
			return true
		default:
			return p.fail(jsonErrObjectMissComma, p.pos)
		}
	}
}

func (p *jsonSyntaxScanner) array(depth int) bool {
	p.pos++ // '['
	p.skipSpace()
	if p.consume(']') {
		return true
	}
	for {
		if !p.value(depth + 1) {
			return false
		}
		p.skipSpace()
		switch {
		case p.consume(','):
			p.skipSpace()
		case p.consume(']'):
			return true
		default:
			return p.fail(jsonErrArrayMissComma, p.pos)
		}
	}
}

// jsonSyntaxError returns RapidJSON's reason and offset for text that is
// not a JSON document; ok is false when RapidJSON would accept it.
func jsonSyntaxError(text string) (reason string, pos int, ok bool) {
	p := &jsonSyntaxScanner{s: text}
	p.skipSpace()
	if p.pos >= len(p.s) {
		return jsonErrDocumentEmpty, p.pos, true
	}
	if p.value(0) {
		p.skipSpace()
		if p.pos < len(p.s) {
			p.fail(jsonErrRootNotSingular, p.pos)
		}
	}
	if p.reason == "" {
		return "", 0, false
	}
	return p.reason, p.at, true
}

// invalidJSONTextError is MySQL's 3141 for argument arg (1-based) of fn,
// whose text is not a JSON document; fallback words a document RapidJSON
// would accept but the engine refused.
func invalidJSONTextError(fn string, arg int, text string, fallback error) error {
	reason, pos, ok := jsonSyntaxError(text)
	if !ok {
		return fmt.Errorf("%s: invalid JSON text in argument %d: %w", strings.ToUpper(fn), arg, fallback)
	}
	return fmt.Errorf("Invalid JSON text in argument %d to function %s: \"%s\" at position %d.", arg, strings.ToLower(fn), reason, pos) //nolint:staticcheck // MySQL's message (3141)
}

// jsonDocumentArgs are the arguments each JSON function reads as a JSON
// document (-1: every argument), in the order MySQL checks them.
var jsonDocumentArgs = map[string][]int{
	"JSON_EXTRACT": {0}, "JSON_KEYS": {0}, "JSON_LENGTH": {0}, "JSON_TYPE": {0},
	"JSON_DEPTH": {0}, "JSON_CONTAINS": {0, 1}, "JSON_CONTAINS_PATH": {0},
	"JSON_SEARCH": {0}, "JSON_SET": {0}, "JSON_INSERT": {0}, "JSON_REPLACE": {0},
	"JSON_REMOVE": {0}, "JSON_ARRAY_APPEND": {0}, "JSON_ARRAY_INSERT": {0},
	"JSON_MERGE_PATCH": {-1}, "JSON_MERGE_PRESERVE": {-1}, "JSON_MERGE": {-1},
	"JSON_OVERLAPS": {0, 1}, "MEMBER_OF": {1}, "JSON_PRETTY": {0},
	"JSON_STORAGE_SIZE": {0}, "JSON_VALUE": {0}, "JSON_VALUE_STRICT": {0},
	"JSON_SCHEMA_VALID":             {0, 1},
	"JSON_SCHEMA_VALIDATION_REPORT": {0, 1},
}

// jsonDocumentArgumentError rewords err, an error of JSON function fn,
// as MySQL's 3141 when one of its document arguments is not JSON text
// (the engine's errors carried Go's decoder messages and, for some
// functions, error 1105). Other errors are returned unchanged.
func jsonDocumentArgumentError(fn string, args []interface{}, err error) error {
	positions, ok := jsonDocumentArgs[fn]
	if !ok || !strings.Contains(strings.ToLower(err.Error()), "invalid json") {
		return err
	}
	if len(positions) == 1 && positions[0] == -1 {
		positions = make([]int, len(args))
		for i := range positions {
			positions[i] = i
		}
	}
	name := strings.ToLower(fn)
	switch fn {
	case "MEMBER_OF":
		name = "member of"
	case "JSON_VALUE_STRICT":
		name = "json_value"
	}
	for _, i := range positions {
		if i >= len(args) {
			continue
		}
		if _, isText := toString(args[i]); !isText {
			continue // a JSON value, not text to parse
		}
		text, ok := jsonDocArg(args, i)
		if !ok {
			continue
		}
		if reason, pos, bad := jsonSyntaxError(text); bad {
			return fmt.Errorf("Invalid JSON text in argument %d to function %s: \"%s\" at position %d.", i+1, name, reason, pos) //nolint:staticcheck // MySQL's message (3141)
		}
	}
	return err
}
