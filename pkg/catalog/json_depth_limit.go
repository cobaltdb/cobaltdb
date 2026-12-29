package catalog

import "errors"

// maxJSONDepth is MySQL's JSON_DOCUMENT_MAX_DEPTH: arrays and objects
// nested deeper are refused wherever JSON text is parsed.
const maxJSONDepth = 100

// errJSONTooDeep is MySQL's 3157.
var errJSONTooDeep = errors.New("The JSON document exceeds the maximum depth.") //nolint:staticcheck // MySQL's message (3157)

// jsonDepthExceededAt is the offset of the bracket that takes text's
// nesting of arrays and objects past maxJSONDepth, or -1; brackets inside
// strings do not count.
func jsonDepthExceededAt(text string) int {
	depth, inString, escaped := 0, false, false
	for i := 0; i < len(text); i++ {
		b := text[i]
		if inString {
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}
			continue
		}
		switch b {
		case '"':
			inString = true
		case '[', '{':
			if depth++; depth > maxJSONDepth {
				return i
			}
		case ']', '}':
			depth--
		}
	}
	return -1
}

// jsonTextTooDeep reports text whose parse MySQL stops at the depth limit:
// the limit is reached before any syntax error ('[' * 101 is 3157, not
// an unterminated array).
func jsonTextTooDeep(text string) bool {
	at := jsonDepthExceededAt(text)
	if at < 0 {
		return false
	}
	_, pos, bad := jsonSyntaxError(text)
	return !bad || at < pos
}

// jsonDepthArgumentError is 3157 when a document argument of JSON
// function fn (JSON_VALID's too) is text nested past the limit.
func jsonDepthArgumentError(fn string, args []interface{}) error {
	positions, ok := jsonDocumentArgs[fn]
	if fn == "JSON_VALID" {
		positions, ok = []int{0}, true
	}
	if !ok {
		return nil
	}
	if len(positions) == 1 && positions[0] == -1 {
		positions = make([]int, len(args))
		for i := range positions {
			positions[i] = i
		}
	}
	for _, i := range positions {
		if i >= len(args) {
			continue
		}
		if _, isText := toString(args[i]); !isText {
			continue
		}
		if text, ok := jsonDocArg(args, i); ok && jsonTextTooDeep(text) {
			return errJSONTooDeep
		}
	}
	return nil
}
