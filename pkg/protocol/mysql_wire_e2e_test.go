package protocol

import (
	"bytes"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// parseInnerMySQLPackets splits a decompressed/uncompressed MySQL stream into
// individual inner packets (stripping the 4-byte MySQL packet header).
func parseInnerMySQLPackets(t *testing.T, stream []byte) [][]byte {
	t.Helper()
	var pkts [][]byte
	for len(stream) > 0 {
		if len(stream) < 4 {
			t.Fatalf("truncated inner MySQL packet header: %d bytes left", len(stream))
		}
		n := int(stream[0]) | int(stream[1])<<8 | int(stream[2])<<16
		stream = stream[4:]
		if len(stream) < n {
			t.Fatalf("truncated inner MySQL packet body: need %d, have %d", n, len(stream))
		}
		pkts = append(pkts, stream[:n])
		stream = stream[n:]
	}
	return pkts
}

// execCompressedQuery sends COM_QUERY over a CLIENT_COMPRESS connection and
// collects all inner packets until the terminal OK/ERR/EOF packet.
func execCompressedQuery(t *testing.T, conn net.Conn, sql string, forceCompress bool) [][]byte {
	t.Helper()
	q := append([]byte{MySQLComQuery}, []byte(sql)...)
	if err := writeCompressedPacket(conn, 0, wrapInnerMySQLPacket(0, q), forceCompress); err != nil {
		t.Fatalf("write compressed query %q: %v", sql, err)
	}
	inner, _, _, _, err := readCompressedPacket(conn)
	if err != nil {
		t.Fatalf("read compressed reply for %q: %v", sql, err)
	}
	pkts := parseInnerMySQLPackets(t, inner)
	if len(pkts) == 0 {
		t.Fatalf("empty reply for %q", sql)
	}
	if pkts[0][0] == 0xff {
		t.Fatalf("MySQL ERR for %q: %q", sql, string(pkts[0]))
	}
	return pkts
}

// extractTextResultRows decodes text-protocol resultset packets (with
// CLIENT_DEPRECATE_EOF) into string slices.
func extractTextResultRows(t *testing.T, pkts [][]byte) [][]string {
	t.Helper()
	if len(pkts) < 2 {
		t.Fatalf("expected resultset packets, got %d", len(pkts))
	}
	colCount, _ := readLenEncInt(pkts[0])
	if int(colCount) == 0 {
		t.Fatalf("zero columns in resultset")
	}
	rowStart := 1 + int(colCount)
	var rows [][]string
	for i := rowStart; i < len(pkts); i++ {
		pkt := pkts[i]
		if len(pkt) > 0 && pkt[0] == 0xfe && len(pkt) < 9 {
			break // terminal EOF/OK marker under CLIENT_DEPRECATE_EOF
		}
		if len(pkt) > 0 && pkt[0] == 0xfe {
			break
		}
		off := 0
		row := make([]string, 0, int(colCount))
		for c := 0; c < int(colCount); c++ {
			if off >= len(pkt) {
				t.Fatalf("row %d col %d truncated", i, c)
			}
			if pkt[off] == 0xfb {
				row = append(row, "NULL")
				off++
				continue
			}
			n, nl := readLenEncInt(pkt[off:])
			off += nl
			row = append(row, string(pkt[off:off+int(n)]))
			off += int(n)
		}
		rows = append(rows, row)
	}
	return rows
}

func TestMySQL8CombinedWireExtensionsEndToEnd(t *testing.T) {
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

	// Negotiate ALL MySQL 8.x extensions simultaneously:
	// CLIENT_COMPRESS + CLIENT_SESSION_TRACK + CLIENT_CONNECT_ATTRS + CLIENT_DEPRECATE_EOF + CLIENT_PLUGIN_AUTH.
	caps := uint32(0x0000a205) |
		mysqlClientCompress |
		mysqlClientSessionTrack |
		mysqlClientConnectAttrs |
		mysqlClientPluginAuth |
		mysqlClientDeprecateEOF
	attrs := [][2]string{
		{"_client_name", "cobalt-e2e-driver"},
		{"program_name", "mysql-8.4-cli"},
		{"app_env", "staging"},
	}
	conn := dialHandshakeWithCaps(t, srv.Addr().String(), caps, "", attrs)

	// 1. Query performance_schema.session_connect_attrs over compressed wire.
	pkts := execCompressedQuery(t, conn, "SELECT ATTR_NAME, ATTR_VALUE FROM performance_schema.session_connect_attrs ORDER BY ATTR_NAME", true)
	attrRows := extractTextResultRows(t, pkts)
	gotAttrs := make(map[string]string, len(attrRows))
	for _, r := range attrRows {
		if len(r) == 2 {
			gotAttrs[r[0]] = r[1]
		}
	}
	if gotAttrs["_client_name"] != "cobalt-e2e-driver" || gotAttrs["program_name"] != "mysql-8.4-cli" || gotAttrs["app_env"] != "staging" {
		t.Fatalf("connect attrs over compressed wire = %v", gotAttrs)
	}

	// 2. Verify SESSION_TRACK_SYSTEM_VARIABLES on compressed OK packet.
	pkts = execCompressedQuery(t, conn, "SET autocommit = 0", false)
	status, _, tracks := decodeOKSessionTrack(t, pkts[0])
	if status&mysqlServerSessionStateChanged == 0 {
		t.Fatalf("expected SERVER_SESSION_STATE_CHANGED on SET autocommit = 0, status=0x%04x", status)
	}
	sysVars := tracks[mysqlSessionTrackSystemVariables]
	foundAutocommit := false
	for _, kv := range sysVars {
		if len(kv) >= 2 && strings.EqualFold(kv[0], "autocommit") && (strings.EqualFold(kv[1], "OFF") || kv[1] == "0") {
			foundAutocommit = true
		}
	}
	if !foundAutocommit {
		t.Fatalf("expected SESSION_TRACK_SYSTEM_VARIABLES autocommit=0, got %v", sysVars)
	}

	// Restore autocommit = 1 for DDL/DML steps.
	execCompressedQuery(t, conn, "SET autocommit = 1", false)

	// 3. Verify SESSION_TRACK_SCHEMA on CREATE DATABASE + USE over compressed wire.
	execCompressedQuery(t, conn, "CREATE DATABASE e2e_shop", false)
	pkts = execCompressedQuery(t, conn, "USE e2e_shop", false)
	status, _, tracks = decodeOKSessionTrack(t, pkts[0])
	if status&mysqlServerSessionStateChanged == 0 {
		t.Fatalf("expected SERVER_SESSION_STATE_CHANGED on USE e2e_shop, status=0x%04x", status)
	}
	schemas := tracks[mysqlSessionTrackSchema]
	if len(schemas) == 0 || len(schemas[0]) == 0 || schemas[0][0] != "e2e_shop" {
		t.Fatalf("expected SESSION_TRACK_SCHEMA e2e_shop, got %v", schemas)
	}

	// 4. Create indexed table and insert 80 rows over compressed wire.
	execCompressedQuery(t, conn, "CREATE TABLE items (id INT PRIMARY KEY, cat VARCHAR(32), price INT, INDEX idx_cat_price (cat, price))", true)
	var b bytes.Buffer
	b.WriteString("INSERT INTO items VALUES ")
	for i := 1; i <= 80; i++ {
		if i > 1 {
			b.WriteByte(',')
		}
		cat := "books"
		if i%2 == 0 {
			cat = "music"
		}
		fmt.Fprintf(&b, "(%d, '%s', %d)", i, cat, i*10)
	}
	execCompressedQuery(t, conn, b.String(), true)

	// 5. Run EXPLAIN ANALYZE on a covering index aggregate query over compressed wire.
	pkts = execCompressedQuery(t, conn, "EXPLAIN ANALYZE SELECT cat, COUNT(*), SUM(price) FROM items WHERE cat = 'books' GROUP BY cat", true)
	explainRows := extractTextResultRows(t, pkts)
	if len(explainRows) == 0 || len(explainRows[0]) == 0 {
		t.Fatalf("expected EXPLAIN ANALYZE output row, got %v", explainRows)
	}
	planText := explainRows[0][0]
	if !strings.Contains(planText, "actual time=") || !strings.Contains(planText, "rows=1") || !strings.Contains(planText, "loops=1") {
		t.Fatalf("EXPLAIN ANALYZE missing real timing/rows over wire: %q", planText)
	}
	if !strings.Contains(strings.ToLower(planText), "covering index") {
		t.Fatalf("EXPLAIN ANALYZE missing covering index plan over wire: %q", planText)
	}

	// 6. Verify SHOW STATUS LIKE 'Select_covering_index' reflects the covering scan over wire.
	pkts = execCompressedQuery(t, conn, "SHOW STATUS LIKE 'Select_covering_index'", false)
	statusRows := extractTextResultRows(t, pkts)
	if len(statusRows) != 1 || len(statusRows[0]) != 2 || statusRows[0][0] != "Select_covering_index" {
		t.Fatalf("unexpected SHOW STATUS rows: %v", statusRows)
	}
	covCount, err := strconv.Atoi(statusRows[0][1])
	if err != nil || covCount < 1 {
		t.Fatalf("Select_covering_index = %q, want >= 1", statusRows[0][1])
	}
}
