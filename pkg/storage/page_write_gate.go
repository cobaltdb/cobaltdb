package storage

import "sync"

// The page write gate. Structures whose updates span several pages (paged
// B+trees: a split rewrites a leaf, its new sibling and the parent) hold it
// shared for each update, and code that makes the data file a consistent
// image (flushing every dirty page, then ending the rollback-journal epoch)
// holds it exclusively, so no update is half applied in that image. Pages
// written between images need no gate: the journal rolls them back.
var pageWriteGate sync.RWMutex

// HoldPageWrites marks a multi-page update in progress until the returned
// function is called.
func HoldPageWrites() func() {
	pageWriteGate.RLock()
	return pageWriteGate.RUnlock
}

// PausePageWrites waits for the multi-page updates in progress and holds
// back new ones until the returned function is called.
func PausePageWrites() func() {
	pageWriteGate.Lock()
	return pageWriteGate.Unlock
}
