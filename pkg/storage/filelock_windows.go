//go:build windows

package storage

import (
	"errors"

	"golang.org/x/sys/windows"
)

// lockFileExclusive takes a non-blocking exclusive lock on the whole file. It
// is released when the handle is closed or the process exits.
func lockFileExclusive(fd uintptr) error {
	ol := new(windows.Overlapped)
	err := windows.LockFileEx(windows.Handle(fd),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0, ol)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return errFileLocked
	}
	return err
}

func lockFileShared(fd uintptr) error {
	ol := new(windows.Overlapped)
	err := windows.LockFileEx(windows.Handle(fd),
		windows.LOCKFILE_FAIL_IMMEDIATELY,
		0, 1, 0, ol)
	if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return errFileLocked
	}
	return err
}
