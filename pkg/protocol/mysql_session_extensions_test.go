package protocol

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func readRawMySQLPacket(conn net.Conn) ([]byte, byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(conn, hdr[:]); err != nil {
		return nil, 0, err
	}
	n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	payload := make([]byte, n)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, 0, err
	}
	return payload, hdr[3], nil
}

func writeRawMySQLPacket(conn net.Conn, seq byte, payload []byte) error {
	hdr := []byte{
		byte(len(payload)),
		byte(len(payload) >> 8),
		byte(len(payload) >> 16),
		seq,
	}
	if _, err := conn.Write(hdr); err != nil {
		return err
	}
	_, err := conn.Write(payload)
	return err
}

func buildConnectAttrsWire(pairs [][2]string) []byte {
	var body []byte
	for _, kv := range pairs {
		body = appendLenEncString(body, kv[0])
		body = appendLenEncString(body, kv[1])
	}
	return appendLenEncBytes(nil, body)
}

func dialHandshakeWithCaps(t *testing.T, addr string, capFlags uint32, dbName string, attrs [][2]string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	// Read server initial handshake packet.
	if _, _, err := readRawMySQLPacket(conn); err != nil {
		t.Fatalf("read handshake: %v", err)
	}

	var resp []byte
	resp = append(resp, 0, 0, 0, 0)
	binary.LittleEndian.PutUint32(resp[0:4], capFlags)
	resp = append(resp, 0, 0, 0, 1) // max packet size
	resp = append(resp, 0x2d)       // utf8mb4
	resp = append(resp, make([]byte, 23)...)
	resp = append(resp, []byte("root")...)
	resp = append(resp, 0x00) // NUL username
	resp = append(resp, 0x00) // empty auth response
	if capFlags&mysqlClientConnectWithDB != 0 {
		resp = append(resp, []byte(dbName)...)
		resp = append(resp, 0x00)
	}
	if capFlags&mysqlClientPluginAuth != 0 {
		resp = append(resp, []byte("mysql_native_password")...)
		resp = append(resp, 0x00)
	}
	if capFlags&mysqlClientConnectAttrs != 0 {
		resp = append(resp, buildConnectAttrsWire(attrs)...)
	}
	if err := writeRawMySQLPacket(conn, 1, resp); err != nil {
		t.Fatalf("write handshake response: %v", err)
	}
	pkt, _, err := readRawMySQLPacket(conn)
	if err != nil {
		t.Fatalf("read handshake OK: %v", err)
	}
	if len(pkt) < 7 || pkt[0] != 0x00 {
		t.Fatalf("expected handshake OK packet, got %x", pkt)
	}
	return conn
}

func decodeOKSessionTrack(t *testing.T, pkt []byte) (status uint16, info string, tracks map[byte][][]string) {
	t.Helper()
	if len(pkt) < 7 || pkt[0] != 0x00 {
		t.Fatalf("not an OK packet: %x", pkt)
	}
	off := 1
	_, n1 := readLenEncInt(pkt[off:])
	off += n1
	_, n2 := readLenEncInt(pkt[off:])
	off += n2
	status = binary.LittleEndian.Uint16(pkt[off : off+2])
	off += 4 // status + warnings
	if off >= len(pkt) {
		return status, "", nil
	}
	infoLen, ni := readLenEncInt(pkt[off:])
	off += ni
	info = string(pkt[off : off+int(infoLen)])
	off += int(infoLen)
	if status&mysqlServerSessionStateChanged == 0 || off >= len(pkt) {
		return status, info, nil
	}
	totalLen, nt := readLenEncInt(pkt[off:])
	off += nt
	data := pkt[off : off+int(totalLen)]
	tracks = map[byte][][]string{}
	pos := 0
	for pos < len(data) {
		typ := data[pos]
		pos++
		entryLen, ne := readLenEncInt(data[pos:])
		pos += ne
		entry := data[pos : pos+int(entryLen)]
		pos += int(entryLen)
		var fields []string
		ep := 0
		for ep < len(entry) {
			fl, nf := readLenEncInt(entry[ep:])
			ep += nf
			fields = append(fields, string(entry[ep:ep+int(fl)]))
			ep += int(fl)
		}
		tracks[typ] = append(tracks[typ], fields)
	}
	return status, info, tracks
}

func TestHandshakeConnectAttrsAndPerformanceSchema(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewMySQLServer(db, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	caps := uint32(0x0000a205) | mysqlClientPluginAuth | mysqlClientConnectAttrs | mysqlClientDeprecateEOF
	conn := dialHandshakeWithCaps(t, srv.Addr().String(), caps, "", [][2]string{
		{"_client_name", "cobalt-test-driver"},
		{"_os", "linux"},
		{"program_name", "mycli"},
	})

	queryText := "SELECT ATTR_NAME, ATTR_VALUE, ORDINAL_POSITION FROM performance_schema.session_connect_attrs ORDER BY ORDINAL_POSITION"
	if err := writeRawMySQLPacket(conn, 0, append([]byte{MySQLComQuery}, []byte(queryText)...)); err != nil {
		t.Fatalf("write query: %v", err)
	}
	// Column count (3), 3 column defs, rows, terminating 0xfe OK packet (CLIENT_DEPRECATE_EOF).
	colCountPkt, _, err := readRawMySQLPacket(conn)
	if err != nil {
		t.Fatalf("read col count: %v", err)
	}
	if len(colCountPkt) != 1 || colCountPkt[0] != 3 {
		t.Fatalf("expected 3 columns, got %x", colCountPkt)
	}
	for i := 0; i < 3; i++ {
		if _, _, err := readRawMySQLPacket(conn); err != nil {
			t.Fatalf("read col def %d: %v", i, err)
		}
	}
	var got [][2]string
	for {
		pkt, _, err := readRawMySQLPacket(conn)
		if err != nil {
			t.Fatalf("read row: %v", err)
		}
		if len(pkt) > 0 && pkt[0] == 0xfe && len(pkt) < 9 {
			break
		}
		// Parse lenenc fields: ATTR_NAME, ATTR_VALUE, ORDINAL_POSITION
		off := 0
		n1, l1 := readLenEncInt(pkt[off:])
		off += l1
		k := string(pkt[off : off+int(n1)])
		off += int(n1)
		n2, l2 := readLenEncInt(pkt[off:])
		off += l2
		v := string(pkt[off : off+int(n2)])
		got = append(got, [2]string{k, v})
	}
	want := [][2]string{
		{"_client_name", "cobalt-test-driver"},
		{"_os", "linux"},
		{"program_name", "mycli"},
	}
	if len(got) != len(want) {
		t.Fatalf("session_connect_attrs got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("attr[%d] = %v, want %v", i, got[i], want[i])
		}
	}

	// COM_CHANGE_USER replaces connect attrs.
	var cu []byte
	cu = append(cu, MySQLComChangeUser)
	cu = append(cu, []byte("root")...)
	cu = append(cu, 0x00)       // user NUL
	cu = append(cu, 0x00)       // empty auth response (len 0)
	cu = append(cu, 0x00)       // empty db NUL
	cu = append(cu, 0x2d, 0x00) // charset utf8mb4
	cu = append(cu, []byte("mysql_native_password")...)
	cu = append(cu, 0x00)
	cu = append(cu, buildConnectAttrsWire([][2]string{{"program_name", "reconnected"}})...)
	if err := writeRawMySQLPacket(conn, 0, cu); err != nil {
		t.Fatalf("write COM_CHANGE_USER: %v", err)
	}
	okPkt, _, err := readRawMySQLPacket(conn)
	if err != nil || len(okPkt) == 0 || okPkt[0] != 0x00 {
		t.Fatalf("COM_CHANGE_USER OK failed: err=%v pkt=%x", err, okPkt)
	}

	// Verify session_account_connect_attrs now reflects the replaced attribute.
	queryAcct := "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_account_connect_attrs"
	if err := writeRawMySQLPacket(conn, 0, append([]byte{MySQLComQuery}, []byte(queryAcct)...)); err != nil {
		t.Fatalf("write acct query: %v", err)
	}
	colCountPkt, _, err = readRawMySQLPacket(conn)
	if err != nil || len(colCountPkt) != 1 || colCountPkt[0] != 2 {
		t.Fatalf("expected 2 columns, err=%v pkt=%x", err, colCountPkt)
	}
	for i := 0; i < 2; i++ {
		if _, _, err := readRawMySQLPacket(conn); err != nil {
			t.Fatalf("read acct col def %d: %v", i, err)
		}
	}
	rowPkt, _, err := readRawMySQLPacket(conn)
	if err != nil {
		t.Fatalf("read acct row: %v", err)
	}
	if !bytes.Contains(rowPkt, []byte("program_name")) || !bytes.Contains(rowPkt, []byte("reconnected")) {
		t.Fatalf("expected replaced connect attr in row, got %q", rowPkt)
	}
}

func TestSessionTrackSchemaAndSystemVariablesInOKPacket(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewMySQLServer(db, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	// 1. Client negotiating CLIENT_SESSION_TRACK receives SESSION_TRACK_SCHEMA on COM_INIT_DB
	// and SESSION_TRACK_SYSTEM_VARIABLES on SET autocommit = 0.
	caps := uint32(0x0000a205) | mysqlClientPluginAuth | mysqlClientSessionTrack | mysqlClientDeprecateEOF
	conn := dialHandshakeWithCaps(t, srv.Addr().String(), caps, "", nil)

	if err := writeRawMySQLPacket(conn, 0, append([]byte{MySQLComInitDB}, []byte("appdb")...)); err != nil {
		t.Fatalf("write COM_INIT_DB: %v", err)
	}
	pkt, _, err := readRawMySQLPacket(conn)
	if err != nil {
		t.Fatalf("read COM_INIT_DB OK: %v", err)
	}
	status, _, tracks := decodeOKSessionTrack(t, pkt)
	if status&mysqlServerSessionStateChanged == 0 {
		t.Fatalf("expected SERVER_SESSION_STATE_CHANGED on COM_INIT_DB OK, status=0x%04x", status)
	}
	if got := tracks[mysqlSessionTrackSchema]; len(got) != 1 || len(got[0]) != 1 || got[0][0] != "appdb" {
		t.Fatalf("expected SESSION_TRACK_SCHEMA=[appdb], got %v", got)
	}

	if err := writeRawMySQLPacket(conn, 0, append([]byte{MySQLComQuery}, []byte("SET autocommit = 0")...)); err != nil {
		t.Fatalf("write SET autocommit: %v", err)
	}
	pkt, _, err = readRawMySQLPacket(conn)
	if err != nil {
		t.Fatalf("read SET OK: %v", err)
	}
	status, _, tracks = decodeOKSessionTrack(t, pkt)
	if status&mysqlServerSessionStateChanged == 0 {
		t.Fatalf("expected SERVER_SESSION_STATE_CHANGED on SET autocommit, status=0x%04x", status)
	}
	foundAutocommit := false
	for _, kv := range tracks[mysqlSessionTrackSystemVariables] {
		if len(kv) == 2 && kv[0] == "autocommit" && kv[1] == "OFF" {
			foundAutocommit = true
		}
	}
	if !foundAutocommit {
		t.Fatalf("expected SESSION_TRACK_SYSTEM_VARIABLES autocommit=OFF, got %v", tracks[mysqlSessionTrackSystemVariables])
	}

	// Next command (COM_PING) must NOT re-emit stale session track state.
	if err := writeRawMySQLPacket(conn, 0, []byte{MySQLComPing}); err != nil {
		t.Fatalf("write COM_PING: %v", err)
	}
	pkt, _, err = readRawMySQLPacket(conn)
	if err != nil {
		t.Fatalf("read COM_PING OK: %v", err)
	}
	status, _, _ = decodeOKSessionTrack(t, pkt)
	if status&mysqlServerSessionStateChanged != 0 {
		t.Fatalf("unexpected SERVER_SESSION_STATE_CHANGED on COM_PING: status=0x%04x", status)
	}

	// 2. Client WITHOUT CLIENT_SESSION_TRACK must NOT receive SERVER_SESSION_STATE_CHANGED.
	legacyCaps := uint32(0x0000a205) | mysqlClientPluginAuth | mysqlClientDeprecateEOF
	legacyConn := dialHandshakeWithCaps(t, srv.Addr().String(), legacyCaps, "", nil)
	if err := writeRawMySQLPacket(legacyConn, 0, append([]byte{MySQLComInitDB}, []byte("appdb")...)); err != nil {
		t.Fatalf("legacy COM_INIT_DB: %v", err)
	}
	pkt, _, err = readRawMySQLPacket(legacyConn)
	if err != nil {
		t.Fatalf("legacy COM_INIT_DB OK: %v", err)
	}
	status, _, _ = decodeOKSessionTrack(t, pkt)
	if status&mysqlServerSessionStateChanged != 0 {
		t.Fatalf("legacy client unexpectedly received SERVER_SESSION_STATE_CHANGED: status=0x%04x", status)
	}
}
