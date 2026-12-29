package protocol

import (
	"context"
	"crypto/tls"
	"net"
	"strings"
	"sync"
	"time"
)

// clientCloseDelay is how long a statement runs before its connection is
// first checked for a client that went away, and the interval of later
// checks.
var clientCloseDelay = 100 * time.Millisecond

// watchClientClose cancels a read-only statement whose client closed its
// connection while the statement runs. The server learnt of the close only
// when it wrote the result: a client that timed out and retried a heavy
// SELECT left each attempt running to its end, and in a churn drill such
// abandoned joins drove the server out of memory. Statements that change
// data still run to their end, as MySQL runs them: a client may send a
// write and close without waiting. stop ends the watch; it is cheap for
// statements shorter than clientCloseDelay (a timer, no goroutine).
func (c *MySQLClient) watchClientClose(sql string, cancel context.CancelFunc) (stop func()) {
	if !closeCancelsStatement(sql) {
		return func() {}
	}
	probe := peerCloseProbe(c.conn)
	if probe == nil {
		return func() {}
	}
	var (
		mu      sync.Mutex
		stopped bool
		timer   *time.Timer
	)
	timer = time.AfterFunc(clientCloseDelay, func() {
		mu.Lock()
		defer mu.Unlock()
		if stopped {
			return
		}
		if probe() {
			cancel()
			return
		}
		timer.Reset(clientCloseDelay)
	})
	return func() {
		mu.Lock()
		stopped = true
		mu.Unlock()
		timer.Stop()
	}
}

// closeCancelsStatement reports whether sql only reads, so that cancelling
// it when its client is gone loses nothing: SELECT (without a WITH prefix,
// which may lead an UPDATE or DELETE), SHOW, DESCRIBE, EXPLAIN, TABLE,
// VALUES and a parenthesized query.
func closeCancelsStatement(sql string) bool {
	s := strings.TrimSpace(sql)
	if s == "" {
		return false
	}
	if s[0] == '(' {
		return true
	}
	end := 0
	for end < len(s) {
		ch := s[end]
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z')) {
			break
		}
		end++
	}
	switch strings.ToUpper(s[:end]) {
	case "SELECT", "SHOW", "DESCRIBE", "DESC", "EXPLAIN", "TABLE", "VALUES":
		return true
	}
	return false
}

// rawConn returns the TCP or Unix connection under conn's TLS, buffering
// and byte-counting layers.
func rawConn(conn net.Conn) net.Conn {
	for {
		switch c := conn.(type) {
		case *tls.Conn:
			conn = c.NetConn()
		case *bufferedConn:
			conn = c.Conn
		case *countingConn:
			conn = c.Conn
		default:
			return conn
		}
	}
}
