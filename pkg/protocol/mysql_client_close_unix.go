//go:build linux || darwin || freebsd || netbsd || openbsd

package protocol

import (
	"errors"
	"net"
	"syscall"
)

// peerCloseProbe returns a check that reports whether the peer of conn
// closed it, looking at the socket without consuming what the client sent
// (a pipelined next command keeps it open), or nil when conn has no
// socket to look at.
func peerCloseProbe(conn net.Conn) func() bool {
	sc, ok := rawConn(conn).(syscall.Conn)
	if !ok {
		return nil
	}
	rc, err := sc.SyscallConn()
	if err != nil {
		return nil
	}
	return func() bool {
		var buf [1]byte
		var n int
		var rerr error
		if err := rc.Read(func(fd uintptr) bool {
			n, _, rerr = syscall.Recvfrom(int(fd), buf[:], syscall.MSG_PEEK|syscall.MSG_DONTWAIT)
			return true
		}); err != nil {
			return false
		}
		if rerr == nil {
			return n == 0
		}
		return errors.Is(rerr, syscall.ECONNRESET) || errors.Is(rerr, syscall.EPIPE) || errors.Is(rerr, syscall.ENOTCONN)
	}
}
