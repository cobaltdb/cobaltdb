package query

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// InvalidCharacterStringError is MySQL's 1300 for bytes that are no
// character of the set a value is converted to: "Invalid utf8mb4
// character string: 'FF'" names up to three bytes from the first bad one.
type InvalidCharacterStringError struct {
	Charset string
	Bytes   string
}

func (e *InvalidCharacterStringError) Error() string {
	return fmt.Sprintf("Invalid %s character string: '%X'", e.Charset, e.Bytes)
}

// CharsetCastEvaluator is implemented by evaluators that know the
// session's sql_mode: StrictCharsetCast records warning 1300 and reports
// whether the session is strict, where a conversion that meets invalid
// bytes is NULL instead of the text before them.
type CharsetCastEvaluator interface {
	StrictCharsetCast(err error) bool
}

// utf8Charset reports a UTF-8 character set name: the sets whose text the
// engine stores unchanged.
func utf8Charset(cs string) bool {
	switch strings.ToLower(cs) {
	case "", "utf8mb4", "utf8", "utf8mb3":
		return true
	}
	return false
}

// checkCharsetCast applies MySQL's check of CAST(x AS CHAR) (or
// CONVERT(x USING utf8mb4)) of bytes that are no UTF-8, which only binary
// strings hold: NULL in a strict session, else the text before the first
// bad byte, with warning 1300 either way.
func (e *CastExpr) checkCharsetCast(ev Evaluator, out interface{}) interface{} {
	switch strings.ToUpper(e.TypeName) {
	case "CHAR", "VARCHAR", "TEXT", "NCHAR":
	default:
		return out
	}
	if !utf8Charset(e.Charset) {
		return out
	}
	var s string
	switch x := out.(type) {
	case string:
		s = x
	case []byte:
		s = string(x)
	default:
		return out
	}
	if utf8.ValidString(s) {
		return out
	}
	bad := 0
	for bad < len(s) {
		r, size := utf8.DecodeRuneInString(s[bad:])
		if r == utf8.RuneError && size <= 1 {
			break
		}
		bad += size
	}
	rest := s[bad:]
	if len(rest) > 3 {
		rest = rest[:3]
	}
	cs := "utf8mb4"
	if e.Charset == "utf8mb3" || e.Charset == "utf8" {
		cs = "utf8mb3"
	}
	ce, ok := ev.(CharsetCastEvaluator)
	if !ok {
		return out
	}
	if ce.StrictCharsetCast(&InvalidCharacterStringError{Charset: cs, Bytes: rest}) {
		return nil
	}
	return s[:bad]
}
