package catalog

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

type funcResult struct {
	val interface{}
	err error
}

// clampSigned converts n to an int within [-(limit+1), limit+1], so huge
// positions and lengths do not overflow.
func clampSigned(n float64, limit int) int {
	switch {
	case math.IsNaN(n):
		return 0
	case n > float64(limit+1):
		return limit + 1
	case n < -float64(limit+1):
		return -(limit + 1)
	}
	return int(n)
}

// clampLength converts a length argument to an int no larger than
// limit+1, so a huge value (18446744073709551615) means "everything"
// rather than overflowing to a negative int.
func clampLength(n float64, limit int) int {
	if math.IsNaN(n) || n <= 0 {
		return 0
	}
	if n > float64(limit+1) {
		return limit + 1
	}
	return int(n)
}

func boundedStringSizeArg(arg interface{}, functionName string, max int) (int, error) {
	n, ok := toFloat64(arg)
	if !ok || n <= 0 {
		return 0, nil
	}
	if math.IsNaN(n) || math.IsInf(n, 0) || n > float64(max) {
		return 0, fmt.Errorf("%s result exceeds maximum allowed size (%d bytes)", functionName, maxStringResultLen)
	}
	return int(n), nil
}

// evaluateStringFunction handles all string-related SQL functions.
// Returns (result, true) if the function was handled, (zero, false) otherwise.
func evaluateStringFunction(funcName string, evalArgs []interface{}) (funcResult, bool) {
	if r, ok := binaryStringFunction(funcName, evalArgs); ok {
		return r, true // BLOB arguments: bytes (catalog_eval_binary_string.go)
	}
	switch funcName {
	case "LENGTH", "LEN":
		return evalStringLen(evalArgs), true
	case "UPPER", "UCASE":
		return evalStringUpper(evalArgs), true
	case "LOWER", "LCASE":
		return evalStringLower(evalArgs), true
	case "TRIM", "LTRIM", "RTRIM":
		return evalStringTrim(funcName, evalArgs), true
	case "SUBSTR", "SUBSTRING":
		return evalStringSubstr(evalArgs), true
	case "CONCAT":
		return evalStringConcat(evalArgs), true
	case "CONCAT_WS":
		return evalStringConcatWS(evalArgs), true
	case "REPLACE":
		return evalStringReplace(evalArgs), true
	case "INSTR":
		return evalStringInstr(evalArgs), true
	case "LOCATE", "POSITION":
		return evalStringLocate(evalArgs), true
	case "SUBSTRING_INDEX":
		return evalStringSubstringIndex(evalArgs), true
	case "ASCII":
		return evalStringAscii(evalArgs), true
	case "PRINTF":
		return evalStringPrintf(evalArgs), true
	case "REVERSE":
		return evalStringReverse(evalArgs), true
	case "REPEAT":
		return evalStringRepeat(evalArgs), true
	case "LEFT":
		return evalStringLeft(evalArgs), true
	case "RIGHT":
		return evalStringRight(evalArgs), true
	case "LPAD":
		return evalStringLPad(evalArgs), true
	case "RPAD":
		return evalStringRPad(evalArgs), true
	case "HEX":
		return evalStringHex(evalArgs), true
	case "UNICODE":
		return evalStringUnicode(evalArgs), true
	case "CHAR":
		return evalStringChar(evalArgs), true
	case "QUOTE":
		return evalStringQuote(evalArgs), true
	case "GLOB":
		return evalStringGlob(evalArgs), true
	default:
		return funcResult{}, false
	}
}

func argString(evalArgs []interface{}, idx int) (string, bool) {
	if idx >= len(evalArgs) || evalArgs[idx] == nil {
		return "", false
	}
	if s, ok := evalArgs[idx].(string); ok {
		return s, true
	}
	return ValueToStringKey(evalArgs[idx]), true
}

func evalStringLen(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("LENGTH requires at least 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	s, _ := argString(evalArgs, 0)
	return funcResult{int64(len(s)), nil}
}

func evalStringUpper(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("UPPER requires at least 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	s, _ := argString(evalArgs, 0)
	return funcResult{toUpperFast(s), nil}
}

func evalStringLower(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("LOWER requires at least 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	s, _ := argString(evalArgs, 0)
	return funcResult{toLowerFast(s), nil}
}

func evalStringTrim(funcName string, evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("%s requires at least 1 argument", funcName)}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	str, _ := argString(evalArgs, 0)
	trimChars := " " // MySQL trims spaces only, not tabs or newlines
	if len(evalArgs) >= 2 && evalArgs[1] != nil {
		trimChars = ValueToStringKey(evalArgs[1])
	}
	switch funcName {
	case "LTRIM":
		return funcResult{strings.TrimLeft(str, trimChars), nil}
	case "RTRIM":
		return funcResult{strings.TrimRight(str, trimChars), nil}
	default:
		return funcResult{strings.Trim(str, trimChars), nil}
	}
}

// runeSubstr implements MySQL/SQLite SUBSTR on character (rune) boundaries so
// multibyte UTF-8 input is never split mid-rune (byte slicing produced invalid
// UTF-8, e.g. SUBSTR('héllo',1,2) -> "h\xc3"). start is 1-based; a negative
// start counts from the end. When hasLen is false the substring runs to the end.
func runeSubstr(str string, start int, hasLen bool, length int) string {
	// MySQL: positions are 1-based, so position 0 yields an empty string;
	// only negative positions count back from the end of the string.
	if start == 0 {
		return ""
	}
	runes := []rune(str)
	n := len(runes)
	var startIdx int
	if start < 0 {
		startIdx = n + start
		if startIdx < 0 {
			return "" // MySQL: SUBSTRING('ab', -3) is '' (it gave 'ab')
		}
	} else {
		startIdx = start - 1
	}
	if startIdx >= n {
		return ""
	}
	if !hasLen {
		return string(runes[startIdx:])
	}
	if length < 0 {
		return ""
	}
	if length > n-startIdx {
		length = n - startIdx
	}
	end := startIdx + length
	return string(runes[startIdx:end])
}

// byteSubstr is runeSubstr over bytes (SUBSTRING of a BLOB).
func byteSubstr(b []byte, start int, hasLen bool, length int) []byte {
	if start == 0 {
		return []byte{}
	}
	n := len(b)
	startIdx := start - 1
	if start < 0 {
		startIdx = n + start
		if startIdx < 0 {
			return []byte{}
		}
	}
	if startIdx >= n {
		return []byte{}
	}
	end := n
	if hasLen {
		if length < 0 {
			return []byte{}
		}
		if length < n-startIdx {
			end = startIdx + length
		}
	}
	return append([]byte(nil), b[startIdx:end]...)
}

func evalStringSubstr(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("SUBSTR requires at least 2 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil {
		return funcResult{nil, nil}
	}
	if len(evalArgs) >= 3 && evalArgs[2] == nil {
		return funcResult{nil, nil}
	}
	if b, ok := evalArgs[0].([]byte); ok {
		// A binary string (BLOB) is cut by bytes: as text its non-UTF-8
		// bytes became U+FFFD.
		start, _ := toFloat64(arithmeticOperand(evalArgs[1]))
		hasLen, length := false, 0.0
		if len(evalArgs) >= 3 {
			hasLen = true
			length, _ = toFloat64(arithmeticOperand(evalArgs[2]))
		}
		return funcResult{byteSubstr(b, clampSigned(math.Round(start), len(b)), hasLen, clampSigned(math.Round(length), len(b))), nil}
	}
	str, _ := argString(evalArgs, 0)
	start, _ := toFloat64(arithmeticOperand(evalArgs[1]))
	limit := len(str) // runes <= bytes
	if len(evalArgs) >= 3 {
		length, _ := toFloat64(arithmeticOperand(evalArgs[2]))
		return funcResult{runeSubstr(str, clampSigned(math.Round(start), limit), true, clampSigned(math.Round(length), limit)), nil}
	}
	return funcResult{runeSubstr(str, clampSigned(math.Round(start), limit), false, 0), nil}
}

func evalStringConcat(evalArgs []interface{}) funcResult {
	var result strings.Builder
	result.Grow(len(evalArgs) * 16)
	for _, arg := range evalArgs {
		// MySQL: CONCAT returns NULL if ANY argument is NULL (unlike CONCAT_WS,
		// which skips NULLs). The old code skipped NULLs here, diverging from the
		// MySQL wire-compat target and from the || operator (which returns NULL).
		if arg == nil {
			return funcResult{nil, nil}
		}
		result.WriteString(ValueToStringKey(arg))
		if result.Len() > maxStringResultLen {
			packetOverflow("concat")
			return funcResult{nil, nil}
		}
	}
	return funcResult{result.String(), nil}
}

func evalStringConcatWS(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("CONCAT_WS requires at least 2 arguments")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	separator := ValueToStringKey(evalArgs[0])
	var parts []string
	for _, arg := range evalArgs[1:] {
		if arg != nil {
			parts = append(parts, ValueToStringKey(arg))
		}
	}
	result := strings.Join(parts, separator)
	if len(result) > maxStringResultLen {
		packetOverflow("concat_ws")
		return funcResult{nil, nil}
	}
	return funcResult{result, nil}
}

func evalStringReplace(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 3 {
		return funcResult{nil, fmt.Errorf("REPLACE requires 3 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil || evalArgs[2] == nil {
		return funcResult{nil, nil}
	}
	str, _ := argString(evalArgs, 0)
	old, _ := argString(evalArgs, 1)
	if old == "" {
		return funcResult{str, nil}
	}
	newStr, _ := argString(evalArgs, 2)
	if replacedLen(str, old, newStr) > maxStringResultLen {
		packetOverflow("replace")
		return funcResult{nil, nil}
	}
	return funcResult{strings.ReplaceAll(str, old, newStr), nil}
}

func evalStringInstr(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("INSTR requires 2 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil {
		return funcResult{nil, nil}
	}
	haystack, _ := argString(evalArgs, 0)
	needle, _ := argString(evalArgs, 1)
	idx := strings.Index(haystack, needle)
	if idx < 0 {
		return funcResult{int64(0), nil}
	}
	// Character (rune) position, not byte offset (MySQL): INSTR('héllo','l') = 3.
	return funcResult{int64(utf8.RuneCountInString(haystack[:idx]) + 1), nil}
}

// evalStringLocate implements LOCATE(substr, str [, pos]) and POSITION(substr, str):
// 1-based index of the first occurrence of substr in str, 0 if not found.
func evalStringLocate(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("LOCATE requires at least 2 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil {
		return funcResult{nil, nil}
	}
	needle, _ := argString(evalArgs, 0)
	haystack, _ := argString(evalArgs, 1)
	// Character-based positions (MySQL): both the optional start and the returned
	// index count runes, not bytes.
	runes := []rune(haystack)
	start := 0
	if len(evalArgs) >= 3 {
		if evalArgs[2] == nil {
			return funcResult{nil, nil}
		}
		if f, ok := toFloat64(arithmeticOperand(evalArgs[2])); ok {
			// MySQL: a position below 1 finds nothing (it searched from
			// the start).
			// A start past the string's end finds nothing, not even
			// an empty substring (LOCATE('', 'abc', 5) is 0).
			if math.IsNaN(f) || f < 1 || f-1 > float64(len(runes)) {
				return funcResult{int64(0), nil}
			}
			start = clampSigned(f, len(runes)) - 1
		}
	}
	if start > len(runes) {
		return funcResult{int64(0), nil}
	}
	if needle == "" {
		// MySQL's Item_func_locate answers an empty substring with the
		// start's BYTE offset + 1: LOCATE('', 'ğü', 3) is 5.
		return funcResult{int64(len(string(runes[:start])) + 1), nil}
	}
	sub := string(runes[start:])
	idx := strings.Index(sub, needle)
	if idx < 0 {
		return funcResult{int64(0), nil}
	}
	return funcResult{int64(start + utf8.RuneCountInString(sub[:idx]) + 1), nil}
}

// evalStringSubstringIndex implements SUBSTRING_INDEX(str, delim, count): the
// substring before the count-th delimiter (from the left if count > 0, from the
// right if count < 0).
func evalStringSubstringIndex(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 3 {
		return funcResult{nil, fmt.Errorf("SUBSTRING_INDEX requires 3 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil || evalArgs[2] == nil {
		return funcResult{nil, nil}
	}
	str, _ := argString(evalArgs, 0)
	delim, _ := argString(evalArgs, 1)
	cf, _ := toFloat64(arithmeticOperand(evalArgs[2]))
	cf = math.Round(cf) // MySQL rounds the count (1.6 is 2)
	if delim == "" || cf == 0 {
		return funcResult{"", nil}
	}
	// Clamp before converting: a count past int64 (9223372036854775807,
	// 18446744073709551615) overflowed to a negative int and sliced out of
	// range.
	limit := float64(len(str) + 1)
	if cf > limit {
		cf = limit
	} else if cf < -limit {
		cf = -limit
	}
	count := int(cf)
	if count > 0 {
		// The count-th occurrence from the left, non-overlapping.
		pos := 0
		for i := 0; i < count; i++ {
			j := strings.Index(str[pos:], delim)
			if j < 0 {
				return funcResult{str, nil}
			}
			if i == count-1 {
				return funcResult{str[:pos+j], nil}
			}
			pos += j + len(delim)
		}
		return funcResult{str, nil}
	}
	// Occurrences are found left to right without overlapping and counted
	// from the end (MySQL 8.4 with utf8mb4: SUBSTRING_INDEX('aaaaaaaaa1',
	// 'aa', -1) is 'a1').
	parts := strings.Split(str, delim)
	if -count >= len(parts) {
		return funcResult{str, nil}
	}
	return funcResult{strings.Join(parts[len(parts)+count:], delim), nil}
}

// evalStringAscii implements ASCII(str): the numeric code of the first byte, 0
// for an empty string.
func evalStringAscii(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("ASCII requires 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	s := ValueToStringKey(evalArgs[0])
	if len(s) == 0 {
		return funcResult{int64(0), nil}
	}
	return funcResult{int64(s[0]), nil}
}

// printfSpec holds the parsed fields of one printf conversion spec:
// %[flags][width][.precision]verb. Width counts runes (the file's
// character-based convention) and is clamped to maxStringResultLen.
type printfSpec struct {
	leftAlign bool // '-'
	plusSign  bool // '+'
	zeroPad   bool // '0'
	spaceSign bool // ' '
	altForm   bool // '#'
	width     int  // minimum field width; 0 = unset
	precision int  // -1 = unset
}

// parsePrintfSpec parses the conversion spec starting at the '%' in
// format[i]. It returns the parsed spec, the verb byte, the index just past
// the verb, and false when the format ends inside the spec (the caller then
// emits a literal '%' and advances one byte, matching the historical behavior
// for dangling specs like "%5").
func parsePrintfSpec(format string, i int) (printfSpec, byte, int, bool) {
	var spec printfSpec
	spec.precision = -1
	j := i + 1
	for j < len(format) && strings.ContainsRune("-+0 #", rune(format[j])) {
		switch format[j] {
		case '-':
			spec.leftAlign = true
		case '+':
			spec.plusSign = true
		case '0':
			spec.zeroPad = true
		case ' ':
			spec.spaceSign = true
		case '#':
			spec.altForm = true
		}
		j++
	}
	for j < len(format) && format[j] >= '0' && format[j] <= '9' {
		if spec.width < maxStringResultLen { // clamp before multiply: no overflow
			spec.width = spec.width*10 + int(format[j]-'0')
			if spec.width > maxStringResultLen {
				spec.width = maxStringResultLen
			}
		}
		j++
	}
	if j < len(format) && format[j] == '.' {
		j++
		spec.precision = 0
		for j < len(format) && format[j] >= '0' && format[j] <= '9' {
			if spec.precision < maxStringResultLen {
				spec.precision = spec.precision*10 + int(format[j]-'0')
				if spec.precision > maxStringResultLen {
					spec.precision = maxStringResultLen
				}
			}
			j++
		}
	}
	if j >= len(format) {
		return spec, 0, 0, false // format ends inside the spec
	}
	return spec, format[j], j + 1, true
}

// isPrintfVerb reports whether verb is a supported conversion character.
func isPrintfVerb(verb byte) bool {
	switch verb {
	case 's', 'q', 'c', 'd', 'i', 'x', 'o', 'f', 'e', 'g':
		return true
	}
	return false
}

// specPad pads body to a minimum rune width: left-aligned appends spaces,
// otherwise leading spaces are added.
func specPad(body string, width int, leftAlign bool) string {
	pad := width - utf8.RuneCountInString(body)
	if pad <= 0 {
		return body
	}
	if leftAlign {
		return body + strings.Repeat(" ", pad)
	}
	return strings.Repeat(" ", pad) + body
}

// specZeroPad widens a rendered numeric field to width by inserting zeros
// after any leading sign and after a 0x/0X alt-form prefix, so "%05d" of -42
// renders "-0042" and "%#08x" of 255 renders "0x0000ff".
func specZeroPad(body string, width int) string {
	pad := width - utf8.RuneCountInString(body)
	if pad <= 0 {
		return body
	}
	sign := ""
	digits := body
	if len(digits) > 0 && (digits[0] == '-' || digits[0] == '+' || digits[0] == ' ') {
		sign, digits = digits[:1], digits[1:]
	}
	if len(digits) >= 2 && digits[0] == '0' && (digits[1] == 'x' || digits[1] == 'X') {
		sign += digits[:2]
		digits = digits[2:]
	}
	return sign + strings.Repeat("0", pad) + digits
}

// formatPrintfInteger renders x for d/i (base 10), x (base 16, lowercase), or
// o (base 8). d/i honor the +/space sign flags; x/o are unsigned (C/SQLite:
// no sign, two's-complement magnitude). '#' adds a 0x prefix for nonzero hex
// and a leading 0 for octal. Precision is a minimum digit count ("%.0d" of 0
// renders empty); the 0 flag is honored only when no precision is given.
func formatPrintfInteger(spec printfSpec, verb byte, x int64) string {
	base := 10
	switch verb {
	case 'x':
		base = 16
	case 'o':
		base = 8
	}
	signed := verb == 'd' || verb == 'i'
	neg := signed && x < 0
	var magnitude uint64
	if signed && x < 0 {
		magnitude = uint64(-(x + 1)) + 1 // #nosec G115 -- MinInt64-safe |x|: -(x+1) >= 0 for every int64 x, so no wrap
	} else {
		magnitude = uint64(x) // #nosec G115 -- %x/%o are unsigned conversions (C/SQLite): deliberate two's-complement bit pattern
	}
	digits := strconv.FormatUint(magnitude, base)
	sign := ""
	switch {
	case neg:
		sign = "-"
	case signed && spec.plusSign:
		sign = "+"
	case signed && spec.spaceSign:
		sign = " "
	}
	prefix := ""
	if spec.altForm && x != 0 {
		switch verb {
		case 'x':
			prefix = "0x"
		case 'o':
			if !strings.HasPrefix(digits, "0") {
				prefix = "0"
			}
		}
	}
	if spec.precision >= 0 {
		if spec.precision == 0 && x == 0 {
			digits = ""
		} else if len(digits) < spec.precision {
			digits = strings.Repeat("0", spec.precision-len(digits)) + digits
		}
	}
	body := sign + prefix + digits
	if utf8.RuneCountInString(body) >= spec.width {
		return body
	}
	if spec.leftAlign {
		return body + strings.Repeat(" ", spec.width-utf8.RuneCountInString(body))
	}
	if spec.zeroPad && spec.precision < 0 {
		return specZeroPad(body, spec.width)
	}
	return strings.Repeat(" ", spec.width-utf8.RuneCountInString(body)) + body
}

// formatPrintfFloat renders f, e, or g with the given precision (default 6;
// an explicit 0 precision for g behaves as 1, per C). The +/space flags apply
// to non-negative values, the 0 flag zero-pads after the sign, and '#' keeps
// a bare decimal point for %f/%e with precision 0 (ignored for %g).
func formatPrintfFloat(spec printfSpec, verb byte, f float64) string {
	prec := spec.precision
	if prec < 0 {
		prec = 6
	}
	var body string
	switch verb {
	case 'e':
		body = strconv.FormatFloat(f, 'e', prec, 64)
		if spec.altForm && prec == 0 {
			body = strings.Replace(body, "e", ".e", 1)
		}
	case 'g':
		p := prec
		if p == 0 {
			p = 1
		}
		body = strconv.FormatFloat(f, 'g', p, 64)
	default: // 'f'
		body = strconv.FormatFloat(f, 'f', prec, 64)
		if spec.altForm && prec == 0 {
			body += "."
		}
	}
	if f >= 0 {
		switch {
		case spec.plusSign:
			body = "+" + body
		case spec.spaceSign:
			body = " " + body
		}
	}
	if utf8.RuneCountInString(body) >= spec.width {
		return body
	}
	if spec.leftAlign {
		return body + strings.Repeat(" ", spec.width-utf8.RuneCountInString(body))
	}
	if spec.zeroPad {
		return specZeroPad(body, spec.width)
	}
	return strings.Repeat(" ", spec.width-utf8.RuneCountInString(body)) + body
}

// formatPrintfString applies precision (maximum runes) and width to a %s/%q
// body. Width and precision count runes, matching the character-based
// convention of the other string functions in this file.
func formatPrintfString(spec printfSpec, body string) string {
	if spec.precision >= 0 {
		runes := []rune(body)
		if len(runes) > spec.precision {
			runes = runes[:spec.precision]
		}
		body = string(runes)
	}
	return specPad(body, spec.width, spec.leftAlign)
}

// evalStringPrintf implements PRINTF(format, ...) with C/SQLite-style
// conversion specs: %s %q %c %d %i %x %o %f %e %g, the - + 0 space # flags,
// a minimum width, and a precision. %% emits one literal % and consumes no
// argument; an unknown or dangling spec emits a literal % and its characters
// are processed as ordinary text; a spec whose argument is missing renders
// empty. Width and precision count runes, not bytes.
func evalStringPrintf(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("PRINTF requires at least 1 argument")}
	}
	format, _ := argString(evalArgs, 0)
	var result strings.Builder
	result.Grow(len(format) + len(evalArgs)*16)
	argIndex := 1
	nextArg := func() (interface{}, bool) {
		if argIndex >= len(evalArgs) {
			return nil, false
		}
		arg := evalArgs[argIndex]
		argIndex++
		return arg, true
	}
	i := 0
	for i < len(format) {
		if format[i] != '%' {
			result.WriteByte(format[i])
			i++
			continue
		}
		if i+1 >= len(format) {
			result.WriteByte('%') // trailing lone %
			i++
			continue
		}
		if format[i+1] == '%' {
			result.WriteByte('%') // %% escape: one literal %, no argument consumed
			i += 2
			continue
		}
		spec, verb, next, ok := parsePrintfSpec(format, i)
		if !ok || !isPrintfVerb(verb) {
			// Dangling spec ("%5" at end of format) or unknown verb ("%z"):
			// a literal %, with the remaining bytes processed as ordinary
			// text and no argument consumed.
			result.WriteByte('%')
			i++
			continue
		}
		i = next
		arg, haveArg := nextArg()
		if haveArg && arg == nil {
			switch verb {
			case 's':
				arg = ""
			case 'q':
				arg = "(NULL)"
			case 'd', 'i', 'x', 'o':
				arg = int64(0)
			case 'f', 'e', 'g':
				arg = float64(0)
			}
		}
		switch verb {
		case 's':
			if haveArg {
				result.WriteString(formatPrintfString(spec, ValueToStringKey(arg)))
			}
		case 'q':
			if haveArg {
				escaped := strings.ReplaceAll(ValueToStringKey(arg), "'", "''")
				result.WriteString(formatPrintfString(spec, escaped))
			}
		case 'c':
			if haveArg {
				var body string
				if f, okF := toFloat64(arg); okF && f >= 0 && f <= utf8.MaxRune && math.Trunc(f) == f {
					body = string(rune(f))
				}
				result.WriteString(specPad(body, spec.width, spec.leftAlign))
			}
		case 'd', 'i', 'x', 'o':
			if haveArg {
				switch x := arg.(type) {
				case int64:
					result.WriteString(formatPrintfInteger(spec, verb, x))
				case int:
					result.WriteString(formatPrintfInteger(spec, verb, int64(x)))
				default:
					if f, okF := toFloat64(arg); okF {
						result.WriteString(formatPrintfInteger(spec, verb, int64(f)))
					}
				}
			}
		case 'f', 'e', 'g':
			if haveArg {
				if f, okF := toFloat64(arg); okF {
					result.WriteString(formatPrintfFloat(spec, verb, f))
				}
			}
		}
	}
	return funcResult{result.String(), nil}
}

func evalStringReverse(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("REVERSE requires 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	str := ValueToStringKey(evalArgs[0])
	runes := []rune(str)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return funcResult{string(runes), nil}
}

func evalStringRepeat(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("REPEAT requires 2 arguments")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	str := ValueToStringKey(evalArgs[0])
	maxCount := maxStringResultLen
	if len(str) > 0 {
		maxCount = maxStringResultLen / len(str)
	}
	if evalArgs[1] == nil {
		return funcResult{nil, nil}
	}
	if str == "" {
		return funcResult{"", nil} // REPEAT('', n) is '' for any n, as in MySQL
	}
	count, err := boundedStringSizeArg(evalArgs[1], "REPEAT", maxCount)
	if err != nil {
		packetOverflow("repeat")
		return funcResult{nil, nil} // past max_allowed_packet: NULL, as in MySQL
	}
	if count <= 0 {
		return funcResult{"", nil}
	}
	return funcResult{strings.Repeat(str, count), nil}
}

func evalStringLeft(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("LEFT requires 2 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil {
		return funcResult{nil, nil} // LEFT('hello', NULL) is NULL
	}
	if b, ok := evalArgs[0].([]byte); ok { // a BLOB: bytes
		n, _ := toFloat64(arithmeticOperand(evalArgs[1]))
		return funcResult{byteSubstr(b, 1, true, clampLength(n, len(b))), nil}
	}
	str := ValueToStringKey(evalArgs[0])
	n, _ := toFloat64(arithmeticOperand(evalArgs[1]))
	ni := clampLength(n, len(str))
	if ni <= 0 {
		return funcResult{"", nil}
	}
	// Character-based (MySQL): LEFT('héllo',2) = "hé", not a byte prefix that
	// splits the é into invalid UTF-8.
	runes := []rune(str)
	if ni >= len(runes) {
		return funcResult{str, nil}
	}
	return funcResult{string(runes[:ni]), nil}
}

func evalStringRight(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("RIGHT requires 2 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil {
		return funcResult{nil, nil} // RIGHT('hello', NULL) is NULL
	}
	if b, ok := evalArgs[0].([]byte); ok { // a BLOB: bytes
		n, _ := toFloat64(arithmeticOperand(evalArgs[1]))
		ni := clampLength(n, len(b))
		if ni <= 0 {
			return funcResult{[]byte{}, nil}
		}
		if ni >= len(b) {
			return funcResult{append([]byte(nil), b...), nil}
		}
		return funcResult{byteSubstr(b, -ni, false, 0), nil}
	}
	str := ValueToStringKey(evalArgs[0])
	n, _ := toFloat64(arithmeticOperand(evalArgs[1]))
	ni := clampLength(n, len(str))
	if ni <= 0 {
		return funcResult{"", nil}
	}
	// Character-based (MySQL): RIGHT('héllo',2) = "lo" on rune boundaries.
	runes := []rune(str)
	if ni >= len(runes) {
		return funcResult{str, nil}
	}
	return funcResult{string(runes[len(runes)-ni:]), nil}
}

func evalStringLPad(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 3 {
		return funcResult{nil, fmt.Errorf("LPAD requires 3 arguments")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	str := ValueToStringKey(evalArgs[0])
	pad := ValueToStringKey(evalArgs[2])
	if evalArgs[1] == nil || evalArgs[2] == nil {
		return funcResult{nil, nil}
	}
	if n, ok := toFloat64(arithmeticOperand(evalArgs[1])); ok && n < 0 {
		return funcResult{nil, nil} // MySQL: a negative length is NULL
	}
	ti, err := boundedStringSizeArg(evalArgs[1], "LPAD", maxStringResultLen)
	if err != nil {
		packetOverflow("lpad")
		return funcResult{nil, nil} // past max_allowed_packet: NULL, as in MySQL
	}
	if ti <= 0 {
		return funcResult{"", nil}
	}
	if ti > utf8.RuneCountInString(str) && ti > maxStringResultLen/4 {
		// MySQL counts the padded result's characters at four bytes
		// (utf8mb4's longest) against max_allowed_packet.
		packetOverflow("lpad")
		return funcResult{nil, nil}
	}
	// Character-based (MySQL): len, truncation, and padding count runes, not
	// bytes, so the result is always valid UTF-8 and the padded length is in
	// characters (LPAD('hé',1,'x') = "h", LPAD('é',3,'ab') = "abé").
	runes := []rune(str)
	if len(runes) >= ti {
		return funcResult{string(runes[:ti]), nil}
	}
	if pad == "" {
		return funcResult{"", nil} // padding needed, nothing to pad with: '' (MySQL)
	}
	// MySQL fills the gap with whole pad copies and truncates the FINAL
	// PARTIAL copy to its FIRST characters (LPAD('a',2,'xyz') = "xa",
	// LPAD('hi',5,'??') = "???hi") — never to padstr's tail.
	padRunes := []rune(pad)
	gap := ti - len(runes)
	full, rem := gap/len(padRunes), gap%len(padRunes)
	prefix := make([]rune, 0, gap)
	for i := 0; i < full; i++ {
		prefix = append(prefix, padRunes...)
	}
	prefix = append(prefix, padRunes[:rem]...)
	return funcResult{string(append(prefix, runes...)), nil}
}

func evalStringRPad(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 3 {
		return funcResult{nil, fmt.Errorf("RPAD requires 3 arguments")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	str := ValueToStringKey(evalArgs[0])
	pad := ValueToStringKey(evalArgs[2])
	if evalArgs[1] == nil || evalArgs[2] == nil {
		return funcResult{nil, nil}
	}
	if n, ok := toFloat64(arithmeticOperand(evalArgs[1])); ok && n < 0 {
		return funcResult{nil, nil} // MySQL: a negative length is NULL
	}
	ti, err := boundedStringSizeArg(evalArgs[1], "RPAD", maxStringResultLen)
	if err != nil {
		packetOverflow("rpad")
		return funcResult{nil, nil} // past max_allowed_packet: NULL, as in MySQL
	}
	if ti <= 0 {
		return funcResult{"", nil}
	}
	if ti > utf8.RuneCountInString(str) && ti > maxStringResultLen/4 {
		// MySQL counts the padded result's characters at four bytes
		// (utf8mb4's longest) against max_allowed_packet.
		packetOverflow("rpad")
		return funcResult{nil, nil}
	}
	// Character-based (MySQL): len, truncation, and padding count runes, not
	// bytes, so the result is always valid UTF-8 and the padded length is in
	// characters (RPAD('héé',2,'x') = "hé", RPAD('é',4,'x') = "éxxx").
	runes := []rune(str)
	if len(runes) >= ti {
		return funcResult{string(runes[:ti]), nil}
	}
	if pad == "" {
		return funcResult{"", nil} // padding needed, nothing to pad with: '' (MySQL)
	}
	for len(runes) < ti {
		runes = append(runes, []rune(pad)...)
	}
	return funcResult{string(runes[:ti]), nil}
}

func evalStringHex(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("HEX requires 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	// A string argument is byte-encoded (MySQL/SQLite): HEX('41') = "3431", not
	// "29". Check the concrete type FIRST — toFloat64 would happily parse a
	// numeric-looking string like '41' as the number 41 and take the wrong branch.
	if s, ok := toString(evalArgs[0]); ok {
		return funcResult{strings.ToUpper(hex.EncodeToString([]byte(s))), nil}
	}
	if i, ok := evalArgs[0].(int64); ok {
		// #nosec G115 -- intentional unsigned reinterpretation (HEX(-1))
		return funcResult{strings.ToUpper(strconv.FormatUint(uint64(i), 16)), nil}
	}
	if u, ok := evalArgs[0].(uint64); ok {
		// BIGINT UNSIGNED values are exact: HEX(18446744073709551615) is
		// sixteen Fs (through a float64 it was 8000000000000000).
		return funcResult{strings.ToUpper(strconv.FormatUint(u, 16)), nil}
	}
	if d, ok := evalArgs[0].(query.Decimal); ok {
		return funcResult{hexOfClampedInteger(query.RoundRat(d.Rat(), 0)), nil}
	}
	if f, ok := toFloat64(evalArgs[0]); ok {
		// A fraction rounds half away from zero first: HEX(1.5) is "2".
		f = math.Round(f)
		// A value past BIGINT is clamped to it, as MySQL reads a number
		// literal's val_int: HEX(1e19) is 7FFFFFFFFFFFFFFF.
		if f >= 1<<63 {
			return funcResult{"7FFFFFFFFFFFFFFF", nil}
		}
		if f < -(1 << 63) {
			return funcResult{"8000000000000000", nil}
		}
		// Numeric HEX treats the value as an unsigned 64-bit integer (MySQL):
		// HEX(-1) is "FFFFFFFFFFFFFFFF", not "-1". FormatInt base-16 emitted a
		// signed "-"-prefixed string, which is never valid hex.
		// #nosec G115 -- intentional unsigned reinterpretation for MySQL HEX semantics (HEX(-1) = "FFFFFFFFFFFFFFFF")
		return funcResult{strings.ToUpper(strconv.FormatUint(uint64(int64(f)), 16)), nil}
	}
	str := ValueToStringKey(evalArgs[0])
	return funcResult{strings.ToUpper(hex.EncodeToString([]byte(str))), nil}
}

func evalStringUnicode(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("UNICODE requires 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{nil, nil}
	}
	str := ValueToStringKey(evalArgs[0])
	if len(str) == 0 {
		return funcResult{nil, nil}
	}
	return funcResult{int64([]rune(str)[0]), nil}
}

func evalStringChar(evalArgs []interface{}) funcResult {
	var result strings.Builder
	result.Grow(len(evalArgs) * 4)
	for _, arg := range evalArgs {
		if arg == nil {
			continue
		}
		// MySQL: a number is rounded (CHAR(77.5) is 'N'), a string read
		// as its leading integer (CHAR('77.6') is 'M').
		var f float64
		var exact uint64
		isExact := false
		switch v := arg.(type) {
		case int64:
			exact, isExact = uint64(v), true
		case uint64:
			// The low 32 bits of a BIGINT UNSIGNED value:
			// CHAR(18446744073709551615) is 0xFFFFFFFF (it was 0x00).
			exact, isExact = v, true
		case string, StringBox:
			s := strings.TrimSpace(ValueToStringKey(v))
			n := 0
			for n < len(s) && (s[n] >= '0' && s[n] <= '9' || n == 0 && (s[n] == '-' || s[n] == '+')) {
				n++
			}
			f, _ = strconv.ParseFloat(s[:n], 64)
		default:
			var ok bool
			if f, ok = toFloat64(arg); !ok {
				continue
			}
			f = math.Round(f)
		}
		// MySQL writes each value as its bytes, most significant first,
		// without leading zero bytes (CHAR(256) is 0x0100, CHAR(0) one
		// 0x00 byte), modulo 2^32; it used to be read as a code point
		// (SQLite's char()), so CHAR(200) gave two UTF-8 bytes.
		var n uint32
		switch {
		case isExact:
			n = uint32(exact)
		case f >= math.MaxInt64:
			n = math.MaxUint32 // past BIGINT it saturates (its low 32 bits are all ones)
		case f <= math.MinInt64:
			n = 0
		default:
			n = uint32(int64(f))
		}
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], n)
		k := 0
		for k < 3 && buf[k] == 0 {
			k++
		}
		result.Write(buf[k:])
	}
	return funcResult{result.String(), nil}
}

func evalStringQuote(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 1 {
		return funcResult{nil, fmt.Errorf("QUOTE requires 1 argument")}
	}
	if evalArgs[0] == nil {
		return funcResult{"NULL", nil}
	}
	s, ok := toString(evalArgs[0])
	if !ok {
		s = ValueToStringKey(evalArgs[0]) // MySQL quotes numbers too: QUOTE(5) is '5'
	}
	return funcResult{"'" + mysqlQuoteReplacer.Replace(s) + "'", nil}
}

// mysqlQuoteReplacer escapes as MySQL's QUOTE does: backslash, single
// quote, NUL and Ctrl-Z get a backslash. QUOTE doubled quotes (SQLite's
// form), which MySQL clients do not read back as the same string.
var mysqlQuoteReplacer = strings.NewReplacer(`\`, `\\`, "'", `\'`, "\x00", `\0`, "\x1a", `\Z`)

// globRegexCache caches compiled GLOB patterns so repeated evaluations of the
// same pattern do not pay a regexp compile per row. Bounded: once full, new
// patterns are compiled per call instead of being stored (compiled regexes
// are immutable and safe for concurrent use, so sync.Map suffices).
var globRegexCache sync.Map // pattern string -> *regexp.Regexp

var globRegexCacheSize atomic.Int64

// maxGlobRegexCacheEntries bounds the compiled-pattern cache; beyond it,
// patterns are compiled per call (correctness is unaffected).
const maxGlobRegexCacheEntries = 1024

// evalStringGlob implements GLOB(pattern, str) with SQLite-style file-globbing
// semantics (docs/MYSQL_COMPATIBILITY.md): * matches any run of characters,
// ? exactly one character, and [...] a character class with ranges ([a-z])
// and ^ negation ([^0-9]); a ] directly after [ or [^ is a literal member and
// an unterminated [ is a literal. Matching is case-sensitive. A pattern whose
// class can never match anything (e.g. the reversed range [z-a]) yields false
// rather than an error, as in SQLite.
func evalStringGlob(evalArgs []interface{}) funcResult {
	if len(evalArgs) < 2 {
		return funcResult{nil, fmt.Errorf("GLOB requires 2 arguments")}
	}
	if evalArgs[0] == nil || evalArgs[1] == nil {
		return funcResult{nil, nil}
	}
	pattern := ValueToStringKey(evalArgs[0])
	str := ValueToStringKey(evalArgs[1])
	re := globRegexFor(pattern)
	if re == nil {
		// Uncompilable pattern (e.g. a reversed character range): matches nothing.
		return funcResult{false, nil}
	}
	return funcResult{re.MatchString(str), nil}
}

// globRegexFor returns the compiled regex for a GLOB pattern, or nil when the
// pattern cannot compile (which, as in SQLite, can never match).
func globRegexFor(pattern string) *regexp.Regexp {
	if re, ok := globRegexCache.Load(pattern); ok {
		return re.(*regexp.Regexp)
	}
	re, err := regexp.Compile(globToRegex(pattern))
	if err != nil {
		return nil
	}
	if globRegexCacheSize.Add(1) <= maxGlobRegexCacheEntries {
		globRegexCache.Store(pattern, re)
	} else {
		globRegexCacheSize.Add(-1)
	}
	return re
}

// globToRegex converts a SQLite-style GLOB pattern into an anchored regular
// expression. * -> .*, ? -> ., bracket expressions via globBracketClass,
// everything else matched literally. ^/$ anchor the whole pattern (Go's $ is
// end-of-text, so there is no trailing-newline surprise).
func globToRegex(pattern string) string {
	runes := []rune(pattern)
	var b strings.Builder
	b.Grow(len(runes) + 8)
	b.WriteByte('^')
	for i := 0; i < len(runes); {
		switch runes[i] {
		case '*':
			b.WriteString(".*")
			i++
		case '?':
			b.WriteByte('.')
			i++
		case '[':
			if cls, next, ok := globBracketClass(runes, i); ok {
				b.WriteString(cls)
				i = next
			} else {
				b.WriteString(`\[`) // unterminated [ matches a literal [
				i++
			}
		default:
			b.WriteString(regexp.QuoteMeta(string(runes[i])))
			i++
		}
	}
	b.WriteByte('$')
	return b.String()
}

// globBracketClass converts the bracket expression beginning at runes[start]
// into a RE2 character class. It returns the class text, the index just past
// the closing ], and false when the expression is unterminated (the caller
// then emits a literal [). Ranges (a-z) are passed through; \, ] and [ are
// escaped so pattern data cannot terminate or nest the class; a leading ] is
// a literal member per the fnmatch/SQLite convention ([]] matches "]").
func globBracketClass(runes []rune, start int) (string, int, bool) {
	i := start + 1
	var b strings.Builder
	b.WriteByte('[')
	if i < len(runes) && runes[i] == '^' {
		b.WriteByte('^')
		i++
	}
	if i < len(runes) && runes[i] == ']' {
		b.WriteString(`\]`) // leading ] is a literal class member
		i++
	}
	for i < len(runes) && runes[i] != ']' {
		switch runes[i] {
		case '\\':
			b.WriteString(`\\`)
		case '[':
			b.WriteString(`\[`)
		default:
			b.WriteRune(runes[i])
		}
		i++
	}
	if i >= len(runes) {
		return "", 0, false // unterminated: caller falls back to a literal [
	}
	b.WriteByte(']')
	return b.String(), i + 1, true
}

// hexOfClampedInteger is HEX of a whole DECIMAL value: clamped to BIGINT
// as MySQL's val_int does (HEX(18446744073709551615.0) is
// 7FFFFFFFFFFFFFFF), negative values in two's complement.
func hexOfClampedInteger(r *big.Rat) string {
	n := r.Num()
	switch {
	case n.Cmp(big.NewInt(math.MaxInt64)) > 0:
		return "7FFFFFFFFFFFFFFF"
	case n.Cmp(big.NewInt(math.MinInt64)) < 0:
		return "8000000000000000"
	}
	// #nosec G115 -- intentional unsigned reinterpretation (HEX(-1))
	return strings.ToUpper(strconv.FormatUint(uint64(n.Int64()), 16))
}
