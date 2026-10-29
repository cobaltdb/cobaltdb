package protocol

import (
	"bufio"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// The status flags of every OK packet read 0x0002 (autocommit on, no
// transaction), so clients that track transaction state from them
// (PyMySQL's autocommit, Connector/J's local transaction state) were told
// autocommit was on after SET autocommit = 0 and that no transaction was
// open inside one. They now follow the session.
func TestMySQLStatusFlagsFollowTransactionState(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := NewMySQLServer(edb, "8.0.0-test")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	conn, err := net.DialTimeout("tcp", srv.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(conn)

	readTestPacket(t, r) // greeting
	resp := make([]byte, 32)
	binary.LittleEndian.PutUint32(resp, 0x00008000|0x00000200) // SECURE_CONNECTION, PROTOCOL_41
	resp = append(resp, "app"...)
	resp = append(resp, 0, 0) // empty auth response
	writeTestPacket(t, conn, resp, 1)
	if ok, _ := readTestPacket(t, r); ok[0] != 0x00 {
		t.Fatalf("login: packet %x (%s)", ok, ok)
	}

	const autocommit, inTrans = MySQLServerStatusAutocommit, MySQLServerStatusInTrans
	for _, step := range []struct {
		sql    string
		status uint16
	}{
		{"CREATE TABLE t (id INTEGER PRIMARY KEY)", autocommit},
		{"BEGIN", autocommit | inTrans},
		{"INSERT INTO t VALUES (1)", autocommit | inTrans},
		{"COMMIT", autocommit},
		{"COMMIT", autocommit}, // no transaction: a no-op, as in MySQL
		{"ROLLBACK", autocommit},
		{"SET autocommit = 0", 0},
		{"INSERT INTO t VALUES (2)", inTrans},
		{"ROLLBACK", 0},
		{"INSERT INTO t VALUES (3)", inTrans},
		{"SET autocommit = 1", autocommit}, // commits
	} {
		writeTestPacket(t, conn, append([]byte{0x03}, step.sql...), 0)
		ok, _ := readTestPacket(t, r)
		if ok[0] != 0x00 || len(ok) < 5 {
			t.Fatalf("%s: packet %x (%s), want OK", step.sql, ok, ok)
		}
		// 0x00, affected rows and last insert id (one byte each here), status.
		if got := binary.LittleEndian.Uint16(ok[3:5]); got != step.status {
			t.Errorf("%s: status flags %#04x, want %#04x", step.sql, got, step.status)
		}
	}
}
