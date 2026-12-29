package catalog

import (
	"strings"
	"sync"
	"time"
)

// lc_time_names: the session's locale for the month and weekday names
// DATE_FORMAT (%M %b %W %a), DAYNAME and MONTHNAME write. The engine binds
// it per statement (BindLCTimeNames); unbound code writes en_US's names.
// STR_TO_DATE and GET_FORMAT keep English, as in MySQL.

var lcTimeNames sync.Map // goroutine id -> *mysqlLocale

// LookupLocale is the canonical name of a locale named (case ignored) or
// numbered by MySQL's id; ok is false for one MySQL does not know.
func LookupLocale(name string) (string, bool) {
	if l := localeNamed(name); l != nil {
		return l.name, true
	}
	return "", false
}

// LocaleByID is the name of MySQL's locale id (SET lc_time_names = 2).
func LocaleByID(id int64) (string, bool) {
	if id < 0 || id >= int64(len(mysqlLocales)) {
		return "", false
	}
	return mysqlLocales[id].name, true
}

func localeNamed(name string) *mysqlLocale {
	for i := range mysqlLocales {
		if strings.EqualFold(mysqlLocales[i].name, name) {
			return &mysqlLocales[i]
		}
	}
	return nil
}

// BindLCTimeNames binds the session's lc_time_names to the calling
// goroutine ("" or en_US binds nothing); the returned function restores
// the outer binding.
func BindLCTimeNames(name string) func() {
	l := localeNamed(name)
	if l == nil || l == &mysqlLocales[0] {
		return func() {}
	}
	gid := goroutineID()
	prev, had := lcTimeNames.Load(gid)
	lcTimeNames.Store(gid, l)
	return func() {
		if had {
			lcTimeNames.Store(gid, prev)
			return
		}
		lcTimeNames.Delete(gid)
	}
}

// boundLocale is the statement's locale (en_US unbound).
func boundLocale() *mysqlLocale {
	if v, ok := lcTimeNames.Load(goroutineID()); ok {
		return v.(*mysqlLocale)
	}
	return &mysqlLocales[0]
}

// localeMonth is month m's name in the statement's locale.
func localeMonth(m time.Month) string {
	return boundLocale().months[m-1]
}

// localeWeekday is weekday d's name (Go's numbering, Sunday 0).
func localeWeekday(d time.Weekday) string {
	return boundLocale().days[(int(d)+6)%7]
}
