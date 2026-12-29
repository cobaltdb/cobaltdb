package query

import (
	"fmt"
	"strings"
)

// invalidArgumentFunctions are the builtins MySQL makes NULL with
// warning 1411 when their argument is no value of their kind (UNHEX('GG'),
// INET_ATON('x'), INET6_NTOA of a string that is no address); its strict
// mode makes the warning the error of a data change. The message names
// the argument as MySQL prints it (the literal 'GG' with its quotes, so
// the message shows them doubled; '`db`.`t`.`s`' for a column).
var invalidArgumentFunctions = map[string]string{
	"UNHEX": "string", "INET_ATON": "string", "INET6_ATON": "string",
	"INET6_NTOA": "string", "INET_NTOA": "integer",
}

// noteInvalidArgument records that 1411 for a NULL result v of e with a
// non-NULL argument.
func noteInvalidArgument(ev Evaluator, e *FunctionCall, args []interface{}, v interface{}) {
	if v != nil || len(args) != 1 || args[0] == nil || len(e.Args) != 1 {
		return
	}
	kind, ok := invalidArgumentFunctions[strings.ToUpper(e.Name)]
	if !ok {
		return
	}
	n, ok := ev.(ConversionNoter)
	if !ok {
		return
	}
	text, ok := errorExprText(ev, e.Args[0])
	if !ok {
		text = fmt.Sprint(args[0])
		if isTextValue(args[0]) {
			text = "'" + text + "'"
		}
	}
	n.NoteConversion(fmt.Errorf("Incorrect %s value: '%s' for function %s", kind, text, strings.ToLower(e.Name))) //nolint:staticcheck // MySQL's message (1411)
}
