package server

import (
	"net"
	"testing"
	"time"
)

// An unauthenticated client could hold a connection slot for the full 300s
// idle timeout without sending anything, so a few slow clients exhausted the
// connection limit. Before authentication the read deadline is now short.
func TestUnauthenticatedIdleConnectionIsDropped(t *testing.T) {
	old := preAuthReadTimeout
	preAuthReadTimeout = 200 * time.Millisecond
	defer func() { preAuthReadTimeout = old }()

	s, err := New(nil, &Config{AuthEnabled: true, DefaultAdminUser: "admin", DefaultAdminPass: "Str0ng-Pass-word!"})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.ListenOnListener(ln) }()

	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	start := time.Now()
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 1)
	if _, err := conn.Read(buf); err == nil {
		t.Fatal("server sent data to an idle unauthenticated client")
	}
	if waited := time.Since(start); waited > 3*time.Second {
		t.Fatalf("idle unauthenticated connection kept open for %v", waited)
	}
}
