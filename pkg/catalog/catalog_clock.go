package catalog

import (
	"sync"
	"time"
)

// Statement clock and session time zone. NOW(), CURRENT_TIMESTAMP,
// CURDATE(), CURTIME() and DEFAULT/ON UPDATE CURRENT_TIMESTAMP read the
// time the statement began, in the session's time zone (MySQL's
// time_zone); UNIX_TIMESTAMP(datetime) and FROM_UNIXTIME read date-times
// in that zone; SYSDATE() reads the current time in it. The engine binds
// both to the executing goroutine (BindClock); parallel workers borrow the
// binding with the subquery cache (lendSubqueryCache). Unbound, the zone is
// UTC, the system_time_zone the server reports.

type statementClock struct {
	now time.Time
	loc *time.Location
}

var statementClocks sync.Map // goroutine id -> statementClock

// BindClock binds a statement clock in loc to the calling goroutine. A
// nested binding keeps the outer statement's clock.
func BindClock(loc *time.Location) func() {
	if loc == nil {
		loc = time.UTC
	}
	gid := goroutineID()
	if _, bound := statementClocks.Load(gid); bound {
		return func() {}
	}
	statementClocks.Store(gid, statementClock{now: time.Now().In(loc), loc: loc})
	return func() { statementClocks.Delete(gid) }
}

func currentClock() (statementClock, bool) {
	v, ok := statementClocks.Load(goroutineID())
	if !ok {
		return statementClock{}, false
	}
	return v.(statementClock), true
}

// clockNow is the statement's start time in the session's zone.
func clockNow() time.Time {
	if c, ok := currentClock(); ok {
		return c.now
	}
	return time.Now().UTC()
}

// clockLocation is the session's time zone.
func clockLocation() *time.Location {
	if c, ok := currentClock(); ok {
		return c.loc
	}
	return time.UTC
}

// lendClock returns a function that binds the caller's clock to another
// goroutine (a parallel worker) and returns its release.
func lendClock() func() func() {
	c, ok := currentClock()
	if !ok {
		return func() func() { return func() {} }
	}
	return func() func() {
		gid := goroutineID()
		if _, has := statementClocks.LoadOrStore(gid, c); has {
			return func() {}
		}
		return func() { statementClocks.Delete(gid) }
	}
}
