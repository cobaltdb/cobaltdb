package protocol

import "testing"

// The server's -max-connections flag only reached the wire protocol; the MySQL
// listener always used its built-in default.
func TestSetMaxConnections(t *testing.T) {
	s := NewMySQLServer(nil, "test")
	s.SetMaxConnections(7)
	if s.maxConnections != 7 {
		t.Fatalf("maxConnections = %d, want 7", s.maxConnections)
	}
	s.SetMaxConnections(0)
	if s.maxConnections != 7 {
		t.Fatalf("SetMaxConnections(0) changed the limit to %d; zero must keep the current value", s.maxConnections)
	}
}
