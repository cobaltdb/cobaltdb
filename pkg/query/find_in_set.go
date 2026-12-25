package query

import (
	"fmt"
	"strings"
)

// foldedFindInSet is FIND_IN_SET of strings that compare folded. MySQL
// compares the needle with each element by my_strnncoll, which counts
// trailing spaces even under a PAD SPACE collation: FIND_IN_SET('a',
// 'A') is 1 but FIND_IN_SET('b', 'a,B ') 0 and FIND_IN_SET(' ', ' ') 1
// (folding the whole set dropped its trailing spaces). ok is false when
// the arguments do not compare folded.
func foldedFindInSet(name string, exprs []Expression, args []interface{}, ev Evaluator) (interface{}, bool) {
	if !strings.EqualFold(name, "FIND_IN_SET") || len(args) != 2 || len(exprs) != 2 {
		return nil, false
	}
	if args[0] == nil || args[1] == nil {
		return nil, false
	}
	f := comparisonFold(ev, exprs[0], exprs[1])
	if f == nil {
		return nil, false
	}
	needle, ok := findInSetText(args[0])
	if !ok {
		return nil, false
	}
	set, ok := findInSetText(args[1])
	if !ok {
		return nil, false
	}
	if set == "" || strings.Contains(needle, ",") {
		return int64(0), true
	}
	key, ok := noPadFold(f, needle)
	if !ok {
		return nil, false
	}
	for i, part := range strings.Split(set, ",") {
		if k, ok := noPadFold(f, part); ok && k == key {
			return int64(i + 1), true
		}
	}
	return int64(0), true
}

// findInSetText is a FIND_IN_SET argument's text.
func findInSetText(v interface{}) (string, bool) {
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case fmt.Stringer:
		return x.String(), true
	}
	return "", false
}

// noPadFold is s folded with its trailing spaces kept apart, so a PAD
// SPACE fold does not drop them.
func noPadFold(f Folder, s string) (string, bool) {
	t := strings.TrimRight(s, " ")
	folded, ok := f.Fold(t).(string)
	if !ok {
		return "", false
	}
	return folded + "\x00" + strings.Repeat(" ", len(s)-len(t)), true
}
