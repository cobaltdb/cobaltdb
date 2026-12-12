//go:build !(linux || darwin || freebsd || netbsd || openbsd || dragonfly || windows)

package storage

// lockFileExclusive is a no-op on platforms without a supported file-locking
// primitive; single-process ownership of the database file is not enforced.
func lockFileExclusive(uintptr) error { return nil }

func lockFileShared(uintptr) error { return nil }
