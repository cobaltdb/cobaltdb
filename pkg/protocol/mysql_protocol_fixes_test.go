package protocol

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

type captureConn struct {
	w *bytes.Buffer
}

func (c *captureConn) Read(b []byte) (int, error)  { return 0, nil }
func (c *captureConn) Write(b []byte) (int, error) { return c.w.Write(b) }
func (c *captureConn) Close() error                { return nil }
func (c *captureConn) LocalAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 3307}
}
func (c *captureConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 54321}
}
func (c *captureConn) SetDeadline(t time.Time) error      { return nil }
func (c *captureConn) SetReadDeadline(t time.Time) error  { return nil }
func (c *captureConn) SetWriteDeadline(t time.Time) error { return nil }

func TestHandshakeCapabilitiesTruthfulAndUTF8MB4(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	c := &MySQLClient{
		server:   srv,
		connID:   1,
		scramble: bytes.Repeat([]byte{'a'}, 20),
	}

	var wireBuf bytes.Buffer
	c.conn = &captureConn{w: &wireBuf}
	if err := c.sendHandshake(); err != nil {
		t.Fatalf("sendHandshake: %v", err)
	}
	raw := wireBuf.Bytes()
	if len(raw) < 4 {
		t.Fatalf("handshake too short: %d", len(raw))
	}
	payload := raw[4:]
	// Skip protocol version (1), NUL-terminated server version, connID (4), scramble1 (8), filler (1).
	verEnd := bytes.IndexByte(payload[1:], 0)
	if verEnd < 0 {
		t.Fatal("missing version NUL")
	}
	off := 1 + verEnd + 1 + 4 + 8 + 1
	capLower := binary.LittleEndian.Uint16(payload[off : off+2])
	charset := payload[off+2]
	capUpper := binary.LittleEndian.Uint16(payload[off+5 : off+7])
	caps := uint32(capLower) | uint32(capUpper)<<16

	const (
		clientCompress     = 0x00000020
		clientConnectAttrs = 0x00100000
		clientSessionTrack = 0x00800000
		clientDeprecateEOF = 0x01000000
		bogusTopBit        = 0x80000000
	)
	for name, bit := range map[string]uint32{
		"BOGUS_TOP_BIT": bogusTopBit,
	} {
		if caps&bit != 0 {
			t.Errorf("handshake falsely advertises %s (caps=0x%08x)", name, caps)
		}
	}
	for name, bit := range map[string]uint32{
		"CLIENT_COMPRESS":      clientCompress,
		"CLIENT_CONNECT_ATTRS": clientConnectAttrs,
		"CLIENT_SESSION_TRACK": clientSessionTrack,
		"CLIENT_DEPRECATE_EOF": clientDeprecateEOF,
	} {
		if caps&bit == 0 {
			t.Errorf("handshake should advertise %s (caps=0x%08x)", name, caps)
		}
	}
	if charset != 0x2d {
		t.Errorf("handshake charset = 0x%02x, want 0x2d (utf8mb4_general_ci)", charset)
	}
}

func TestDeprecateEOFFramingTextAndPrepare(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(context.Background(), "CREATE TABLE eof_t (id INTEGER PRIMARY KEY)"); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := db.Exec(context.Background(), "INSERT INTO eof_t VALUES (7)"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server:       srv,
		conn:         &captureConn{w: &wireBuf},
		connID:       1,
		capabilities: mysqlClientDeprecateEOF,
	}
	c.resetSession()

	// Text SELECT under CLIENT_DEPRECATE_EOF: 4 packets total
	// (1: col count, 2: col def, 3: row, 4: 7-byte 0xfe OK packet — NO intermediate EOF).
	if err := c.handleQuery("SELECT id FROM eof_t"); err != nil {
		t.Fatalf("handleQuery: %v", err)
	}
	pkts := splitMySQLWirePackets(t, wireBuf.Bytes())
	if len(pkts) != 4 {
		t.Fatalf("expected 4 packets under CLIENT_DEPRECATE_EOF (no intermediate EOF), got %d", len(pkts))
	}
	last := pkts[len(pkts)-1]
	if len(last) != 7 || last[0] != 0xfe || last[1] != 0x00 || last[2] != 0x00 {
		t.Fatalf("expected 7-byte 0xfe OK packet terminator, got %x", last)
	}

	// COM_STMT_PREPARE under CLIENT_DEPRECATE_EOF: 1 OK + 1 param + 1 col = 3 packets (no EOFs).
	wireBuf.Reset()
	c.sequence = 0
	if err := c.handleStmtPrepare("SELECT id FROM eof_t WHERE id = ?"); err != nil {
		t.Fatalf("handleStmtPrepare: %v", err)
	}
	prepPkts := splitMySQLWirePackets(t, wireBuf.Bytes())
	if len(prepPkts) != 3 {
		t.Fatalf("expected 3 COM_STMT_PREPARE packets under CLIENT_DEPRECATE_EOF, got %d", len(prepPkts))
	}
}

func splitMySQLWirePackets(t *testing.T, raw []byte) [][]byte {
	t.Helper()
	var out [][]byte
	for len(raw) >= 4 {
		n := int(raw[0]) | int(raw[1])<<8 | int(raw[2])<<16
		raw = raw[4:]
		if len(raw) < n {
			t.Fatalf("truncated wire packet: need %d have %d", n, len(raw))
		}
		out = append(out, raw[:n])
		raw = raw[n:]
	}
	return out
}

func TestQuoteMySQLIdentifierAllowsUnderscoreAndFieldListWorks(t *testing.T) {
	got, err := quoteMySQLIdentifier("user_profiles")
	if err != nil {
		t.Fatalf("quoteMySQLIdentifier('user_profiles') failed: %v", err)
	}
	if got != `"user_profiles"` {
		t.Fatalf("got %q, want %q", got, `"user_profiles"`)
	}
	if _, err := quoteMySQLIdentifier("bad%name"); err == nil {
		t.Fatal("expected error for percent wildcard")
	}

	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(context.Background(), "CREATE TABLE user_profiles (id INTEGER PRIMARY KEY, full_name TEXT, email TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server:   srv,
		conn:     &captureConn{w: &wireBuf},
		connID:   1,
		sequence: 0,
	}
	c.resetSession()

	// COM_FIELD_LIST for "user_profiles\0%name%" should return only full_name + EOF.
	if err := c.handleFieldList([]byte("user_profiles\x00%name%")); err != nil {
		t.Fatalf("handleFieldList: %v", err)
	}
	if bytes.Contains(wireBuf.Bytes(), []byte("invalid table name")) {
		t.Fatalf("COM_FIELD_LIST rejected underscore table name: %q", wireBuf.Bytes())
	}
	if !bytes.Contains(wireBuf.Bytes(), []byte("full_name")) {
		t.Fatalf("COM_FIELD_LIST missing matching column full_name")
	}
	if bytes.Contains(wireBuf.Bytes(), []byte("email")) {
		t.Fatalf("COM_FIELD_LIST wildcard failed to filter out email")
	}
}

func TestStmtPrepareRespectsSessionDoubleQuotedStringsAndPipesAsOr(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(context.Background(), "CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server: srv,
		conn:   &captureConn{w: &wireBuf},
		connID: 1,
	}
	c.resetSession()

	// Default MySQL session has double-quoted strings and || as logical OR.
	if err := c.handleStmtPrepare(`SELECT id FROM t WHERE name = "alice" || id = ?`); err != nil {
		t.Fatalf("handleStmtPrepare: %v", err)
	}
	raw := wireBuf.Bytes()
	if len(raw) < 5 || raw[4] != 0x00 {
		t.Fatalf("expected COM_STMT_PREPARE OK packet (0x00), got %x (%q)", raw, raw)
	}
}

func TestResetConnectionPreservesSelectedDatabase(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server: srv,
		conn:   &captureConn{w: &wireBuf},
		connID: 1,
	}
	c.resetSession()
	c.useDatabase("app_db")

	if err := c.handleResetConnection(); err != nil {
		t.Fatalf("handleResetConnection: %v", err)
	}
	if c.database != "app_db" {
		t.Fatalf("COM_RESET_CONNECTION wiped c.database: got %q, want %q", c.database, "app_db")
	}
	if got := c.session.Database(); got != "app_db" {
		t.Fatalf("COM_RESET_CONNECTION wiped session.Database(): got %q, want %q", got, "app_db")
	}
}

func TestIsExecOnlyStatementClassification(t *testing.T) {
	execCases := []string{
		"INSERT INTO t VALUES (1)",
		"UPDATE t SET a = 1 WHERE id = 2",
		"DELETE FROM t WHERE id = 2",
		"CREATE TABLE foo (id INT)",
		"SET autocommit = 0",
		"BEGIN",
		"COMMIT",
		"ROLLBACK",
		"USE mydb",
		"TRUNCATE TABLE t",
	}
	for _, sql := range execCases {
		if !isExecOnlyStatement(sql) {
			t.Errorf("isExecOnlyStatement(%q) = false, want true", sql)
		}
	}
	queryOrAmbiguous := []string{
		"SELECT * FROM t",
		"SHOW TABLES",
		"DESCRIBE t",
		"EXPLAIN SELECT 1",
		"INSERT INTO t VALUES (1) RETURNING id",
		"UPDATE t SET a = 1 RETURNING *",
		"DELETE FROM t RETURNING id",
		"CALL my_proc()",
		"WITH cte AS (SELECT 1) SELECT * FROM cte",
		"/* leading comment */ SELECT 1",
		"(SELECT 1) UNION (SELECT 2)",
	}
	for _, sql := range queryOrAmbiguous {
		if isExecOnlyStatement(sql) {
			t.Errorf("isExecOnlyStatement(%q) = true, want false", sql)
		}
	}
}

func TestStmtExecuteSupportsParameterCountAvailableFlag(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(context.Background(), "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)"); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := db.Exec(context.Background(), "INSERT INTO items VALUES (7, 'cobalt')"); err != nil {
		t.Fatalf("insert: %v", err)
	}

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	var wireBuf bytes.Buffer
	c := &MySQLClient{
		server: srv,
		conn:   &captureConn{w: &wireBuf},
		connID: 1,
	}
	c.resetSession()

	if err := c.handleStmtPrepare("SELECT label FROM items WHERE id = ?"); err != nil {
		t.Fatalf("handleStmtPrepare: %v", err)
	}
	wireBuf.Reset()

	// Build MySQL 8.0+ COM_STMT_EXECUTE packet with flags = 0x08 (PARAMETER_COUNT_AVAILABLE)
	// stmt_id=1 (4B) | flags=0x08 (1B) | iter_count=1 (4B) | param_count=1 (1B lenenc)
	// | null_bitmap=0x00 (1B) | new_params_bound=1 (1B) | type=LONG (0x03, 0x00) | value=7 (4B LE)
	pkt := []byte{
		1, 0, 0, 0, // stmt_id = 1
		0x08,       // flags = PARAMETER_COUNT_AVAILABLE
		1, 0, 0, 0, // iteration_count = 1
		1,    // lenenc parameter_count = 1
		0x00, // null_bitmap
		0x01, // new_params_bound = 1
		MySQLTypeLong, 0x00,
		7, 0, 0, 0, // value = 7
	}
	if err := c.handleStmtExecute(pkt); err != nil {
		t.Fatalf("handleStmtExecute: %v", err)
	}
	if !bytes.Contains(wireBuf.Bytes(), []byte("cobalt")) {
		t.Fatalf("expected binary result set containing 'cobalt', got %x (%q)", wireBuf.Bytes(), wireBuf.Bytes())
	}
}

func TestReadInfilePacketEnforcesMaxAllowedPacket(t *testing.T) {
	db, err := engine.Open(":memory:", engine.EmbeddedOptions())
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	srv := NewMySQLServer(db, "8.4.0-cobaltdb")
	// Set a small max_allowed_packet (1024 bytes).
	if err := srv.SetMaxAllowedPacket(1024); err != nil {
		t.Fatalf("SetMaxAllowedPacket: %v", err)
	}

	// Send a packet header claiming 4096 bytes (> 1024).
	hdr := []byte{0x00, 0x10, 0x00, 0x02} // length = 4096, seq = 2
	c := &MySQLClient{
		server: srv,
		reader: bufio.NewReader(bytes.NewReader(hdr)),
	}
	_, err = c.readInfilePacket()
	if err == nil || !strings.Contains(err.Error(), "exceeds max_allowed_packet") {
		t.Fatalf("readInfilePacket err = %v, want exceeds max_allowed_packet error", err)
	}
}
