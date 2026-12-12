//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package storage

import (
	"errors"
	"syscall"
)

// lockFileExclusive takes a non-blocking exclusive advisory lock on fd. The
// lock belongs to the open file description, so it is released when the file
// is closed or the process exits — including on a crash.
func lockFileExclusive(fd uintptr) error {
	err := syscall.Flock(int(fd), syscall.LOCK_EX|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return errFileLocked
	}
	return err
}

// lockFileShared takes a non-blocking shared advisory lock on fd so multiple
// read-only openers can coexist while still refusing concurrent read-write
// ownership.
func lockFileShared(fd uintptr) error {
	err := syscall.Flock(int(fd), syscall.LOCK_SH|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return errFileLocked
	}
	return err
}
