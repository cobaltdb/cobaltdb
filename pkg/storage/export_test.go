package storage

import "os"

// WALFile is the file interface the WAL writes through (tests only).
type WALFile = walFile

// SetWALOpenFileForTest replaces how the WAL opens its file, so tests in
// storage_test can wrap the file of a WAL that another package opens.
// restore puts the default back.
func SetWALOpenFileForTest(open func(path string, flag int, perm os.FileMode) (WALFile, error)) (restore func()) {
	old := walOpenFile
	walOpenFile = open
	return func() { walOpenFile = old }
}
