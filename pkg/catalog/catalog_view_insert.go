package catalog

import "sync"

// insertViews holds, per goroutine, the view an INSERT writes through
// (BindInsertView): MySQL names it when a NOT NULL column of the base table
// without a default is left out (1423, "Field of view 'v' underlying table
// doesn't have a default value") instead of the column (1364).
var insertViews sync.Map // goroutine id -> view name

// BindInsertView marks the calling goroutine's INSERT as written through
// view until the returned function runs.
func BindInsertView(view string) func() {
	gid := goroutineID()
	prev, had := insertViews.Load(gid)
	insertViews.Store(gid, view)
	return func() {
		if had {
			insertViews.Store(gid, prev)
			return
		}
		insertViews.Delete(gid)
	}
}

// insertView is the view the calling goroutine's INSERT writes through,
// or "".
func insertView() string {
	if v, ok := insertViews.Load(goroutineID()); ok {
		return v.(string)
	}
	return ""
}
