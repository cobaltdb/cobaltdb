package catalog

import (
	"strings"
	"sync"
)

// MySQL's Field_enum::store reads a short digit string that names no
// member as the member's index, and '0' is the index of the error value
// '', stored without a warning (INSERT ... VALUES ('0'), and ALTER TABLE
// ... MODIFY of a number column to ENUM, which copies the values as text).
// The check an ENUM type implies refuses '' (a strict write of '' is
// 1265), so enforceColumnTypes marks the row slots it gave '' this way
// and checkRowConstraintsFrom lets them pass.

var enumZeroSlots sync.Map // goroutine id -> *[]*interface{}

// maxEnumZeroSlots bounds the slots kept per goroutine: a slot no check
// consumes (a value converted for ALTER TABLE) is dropped later.
const maxEnumZeroSlots = 8

// enumZeroText reports a string MySQL's Field_enum::store reads as the
// index 0: trailing spaces dropped, shorter than six characters, leading
// spaces and then zeros only ('0', '00', ' 0').
func enumZeroText(s string) bool {
	s = strings.TrimRight(s, " ")
	if len(s) == 0 || len(s) >= 6 {
		return false
	}
	t := strings.TrimLeft(s, " \t\n")
	if t == "" {
		return false
	}
	for _, r := range t {
		if r != '0' {
			return false
		}
	}
	return true
}

// noteEnumZero marks slot as holding the error value (the empty string) written as '0'.
func noteEnumZero(slot *interface{}) {
	gid := goroutineID()
	v, _ := enumZeroSlots.LoadOrStore(gid, &[]*interface{}{})
	list := v.(*[]*interface{})
	if len(*list) >= maxEnumZeroSlots {
		*list = (*list)[1:]
	}
	*list = append(*list, slot)
}

// takeEnumZero reports whether slot was marked by noteEnumZero and still
// holds the empty string, and forgets the mark.
func takeEnumZero(slot *interface{}) bool {
	gid := goroutineID()
	v, ok := enumZeroSlots.Load(gid)
	if !ok {
		return false
	}
	list := v.(*[]*interface{})
	for i, p := range *list {
		if p != slot {
			continue
		}
		*list = append((*list)[:i], (*list)[i+1:]...)
		if len(*list) == 0 {
			enumZeroSlots.Delete(gid)
		}
		s, isText := (*slot).(string)
		return isText && s == ""
	}
	return false
}
