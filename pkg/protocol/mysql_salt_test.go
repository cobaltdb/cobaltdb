package protocol

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// MySQL Connector/J reads the handshake scramble as an ASCII string, so a
// random byte above 127 became '?' and every Java login failed with
// "Access denied"; a 0 byte ended the NUL-terminated second part early.
// Scrambles use bytes 1..127 without '$', as MySQL's.
func TestMySQLSaltBytes(t *testing.T) {
	b := make([]byte, 256)
	for i := range b {
		b[i] = byte(i)
	}
	mysqlSaltBytes(b)
	for i, c := range b {
		if c == 0 || c > 127 || c == '$' {
			t.Fatalf("byte %d became %d", i, c)
		}
	}

	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := NewMySQLServer(db, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	for n := 0; n < 20; n++ {
		conn, err := net.DialTimeout("tcp", srv.Addr().String(), 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		r := bufio.NewReader(conn)
		hdr := make([]byte, 4)
		if _, err := r.Read(hdr); err != nil {
			t.Fatal(err)
		}
		payload := make([]byte, int(hdr[0])|int(hdr[1])<<8|int(hdr[2])<<16)
		if _, err := r.Read(payload); err != nil {
			t.Fatal(err)
		}
		conn.Close()
		i := 1
		for payload[i] != 0 { // server version
			i++
		}
		i += 1 + 4 // NUL, connection id
		part1 := payload[i : i+8]
		i += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10
		part2 := payload[i : i+12]
		for _, c := range append(append([]byte{}, part1...), part2...) {
			if c == 0 || c > 127 || c == '$' {
				t.Fatalf("handshake scramble byte %d", c)
			}
		}
	}
}
