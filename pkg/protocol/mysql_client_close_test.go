package protocol

import (
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// The probe sees a client's close through the server's connection layers,
// and not a client that is only quiet or that sent its next command.
func TestPeerCloseProbe(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	var n atomic.Int64
	probe := peerCloseProbe(&countingConn{Conn: server, received: &n, sent: &n})
	if probe == nil {
		t.Fatal("no probe for a TCP connection")
	}
	if probe() {
		t.Fatal("an open, quiet connection reads as closed")
	}
	if _, err := client.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if probe() {
		t.Fatal("a connection with pending data reads as closed")
	}
	buf := make([]byte, 3)
	if _, err := server.Read(buf); err != nil {
		t.Fatal(err)
	}
	client.Close()
	time.Sleep(20 * time.Millisecond)
	if !probe() {
		t.Fatal("a closed connection reads as open")
	}
}

func TestCloseCancelsStatement(t *testing.T) {
	for sql, want := range map[string]bool{
		"SELECT 1": true, "  select * from t": true, "SHOW TABLES": true, "(SELECT 1)": true,
		"EXPLAIN SELECT 1": true, "TABLE t": true, "DESC t": true,
		"INSERT INTO t VALUES (1)": false, "UPDATE t SET a = 1": false, "WITH c AS (SELECT 1) DELETE FROM t": false,
		"CALL p()": false, "LOAD DATA LOCAL INFILE 'f' INTO TABLE t": false, "": false,
	} {
		if got := closeCancelsStatement(sql); got != want {
			t.Errorf("closeCancelsStatement(%q) = %v", sql, got)
		}
	}
}
