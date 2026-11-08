package catalog

import "sync"

// LAST_INSERT_ID(expr) returns expr and makes it the session's last insert
// id, reported in the statement's OK packet: `UPDATE seq SET value =
// LAST_INSERT_ID(value + 1)` is MySQL's sequence idiom (Matomo numbers its
// archives with it, and read 0 for every archive). The engine binds a
// holder per statement (BindExplicitLastInsertID) and the function stores
// the value in it.

var explicitLastInsertIDs sync.Map // goroutine id -> *explicitLastInsertID

type explicitLastInsertID struct {
	value int64
	set   bool
}

// BindExplicitLastInsertID starts recording LAST_INSERT_ID(expr) on the
// calling goroutine; get reports the last value recorded, and done ends
// the recording.
func BindExplicitLastInsertID() (get func() (int64, bool), done func()) {
	gid := goroutineID()
	h := &explicitLastInsertID{}
	prev, had := explicitLastInsertIDs.Load(gid)
	explicitLastInsertIDs.Store(gid, h)
	return func() (int64, bool) { return h.value, h.set }, func() {
		if had {
			explicitLastInsertIDs.Store(gid, prev)
			return
		}
		explicitLastInsertIDs.Delete(gid)
	}
}

func noteExplicitLastInsertID(v interface{}) {
	h, ok := explicitLastInsertIDs.Load(goroutineID())
	if !ok {
		return
	}
	if n, ok := toInt(v); ok {
		holder := h.(*explicitLastInsertID)
		holder.value, holder.set = int64(n), true
	}
}
