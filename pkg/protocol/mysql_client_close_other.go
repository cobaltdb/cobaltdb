//go:build !(linux || darwin || freebsd || netbsd || openbsd)

package protocol

import "net"

// peerCloseProbe is not available here: statements run to their end.
func peerCloseProbe(net.Conn) func() bool { return nil }
