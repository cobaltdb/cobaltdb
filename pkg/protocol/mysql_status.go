package protocol

import (
	"net"
	"sync/atomic"
)

// countingConn counts the bytes a connection reads and writes, for
// Bytes_received/Bytes_sent (phpMyAdmin's status page failed without
// them: Undefined array key "Bytes_received").
type countingConn struct {
	net.Conn
	received, sent *atomic.Int64
}

func (c *countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.received.Add(int64(n))
	return n, err
}

func (c *countingConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.sent.Add(int64(n))
	return n, err
}

// statusVariables are the server's connection counters for SHOW STATUS
// (engine.DB.AddStatusSource).
func (s *MySQLServer) statusVariables() map[string]int64 {
	s.mu.Lock()
	connected := int64(len(s.clients))
	sessions := make([]*MySQLClient, 0, len(s.sessions))
	for _, c := range s.sessions {
		sessions = append(sessions, c)
	}
	s.mu.Unlock()
	running := int64(0)
	for _, c := range sessions {
		if _, _, info, _ := c.activity.snapshot(); info != "" {
			running++
		}
	}
	return map[string]int64{
		"Threads_connected":    connected,
		"Threads_running":      running,
		"Connections":          s.connections.Load(),
		"Aborted_connects":     s.abortedConnects.Load(),
		"Aborted_clients":      s.abortedClients.Load(),
		"Max_used_connections": s.maxUsed.Load(),
		"Bytes_received":       s.bytesReceived.Load(),
		"Bytes_sent":           s.bytesSent.Load(),
	}
}
