package catalog

import (
	"fmt"
	"strings"
)

// NOW(fsp), CURTIME(fsp), UTC_TIMESTAMP(fsp), SYSDATE(fsp) and their
// synonyms take a fractional-seconds precision (0-6) in MySQL; the
// argument was ignored, so NOW(3) had no milliseconds. The handlers are
// wrapped here, after every file's init has registered them (Go runs a
// package's init functions in file name order).

func init() {
	for _, name := range []string{"NOW", "CURRENT_TIMESTAMP", "LOCALTIME", "LOCALTIMESTAMP", "SYSDATE", "UTC_TIMESTAMP", "CURTIME", "CURRENT_TIME", "UTC_TIME"} {
		h, ok := scalarFunctionHandlers[name]
		if !ok {
			continue
		}
		name, h := name, h
		scalarFunctionHandlers[name] = func(args []interface{}) (interface{}, error) {
			if len(args) == 0 || args[0] == nil {
				return h(nil)
			}
			fsp, ok := toInt(args[0])
			if !ok || fsp < 0 || fsp > 6 {
				return nil, fmt.Errorf("Too-big precision %v specified for '%s'. Maximum is 6.", args[0], strings.ToLower(name)) //nolint:staticcheck // MySQL's message (1426)
			}
			v, err := h(nil)
			if err != nil || fsp == 0 {
				return v, err
			}
			s, isText := v.(string)
			if !isText {
				return v, nil
			}
			return s + "." + fmt.Sprintf("%09d", clockNow().Nanosecond())[:fsp], nil
		}
	}
}
