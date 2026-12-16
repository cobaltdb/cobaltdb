package protocol

import (
	"bufio"
	"bytes"
	"compress/zlib"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func wrapInnerMySQLPacket(seq byte, payload []byte) []byte {
	out := make([]byte, 4+len(payload))
	out[0] = byte(len(payload))
	out[1] = byte(len(payload) >> 8)
	out[2] = byte(len(payload) >> 16)
	out[3] = seq
	copy(out[4:], payload)
	return out
}

func writeCompressedPacket(conn net.Conn, compSeq byte, inner []byte, forceCompress bool) error {
	payload := inner
	uncompLen := 0
	if forceCompress || len(inner) >= mysqlCompressMinBytes {
		var buf bytes.Buffer
		zw := zlib.NewWriter(&buf)
		if _, err := zw.Write(inner); err != nil {
			return err
		}
		if err := zw.Close(); err != nil {
			return err
		}
		payload = buf.Bytes()
		uncompLen = len(inner)
	}
	var hdr [7]byte
	binary.LittleEndian.PutUint32(hdr[0:4], mysqlPacketLength(len(payload)))
	hdr[3] = compSeq
	hdr[4] = byte(uncompLen)
	hdr[5] = byte(uncompLen >> 8)
	hdr[6] = byte(uncompLen >> 16)
	if _, err := conn.Write(hdr[:]); err != nil {
		return err
	}
	_, err := conn.Write(payload)
	return err
}

func readCompressedPacket(conn net.Conn) (inner []byte, compSeq byte, compLen, uncompLen int, err error) {
	var hdr [7]byte
	if _, err = io.ReadFull(conn, hdr[:]); err != nil {
		return nil, 0, 0, 0, err
	}
	compLen = int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
	compSeq = hdr[3]
	uncompLen = int(hdr[4]) | int(hdr[5])<<8 | int(hdr[6])<<16
	raw := make([]byte, compLen)
	if _, err = io.ReadFull(conn, raw); err != nil {
		return nil, compSeq, compLen, uncompLen, err
	}
	if uncompLen == 0 {
		return raw, compSeq, compLen, 0, nil
	}
	zr, zerr := zlib.NewReader(bytes.NewReader(raw))
	if zerr != nil {
		return nil, compSeq, compLen, uncompLen, zerr
	}
	defer zr.Close()
	inner, err = io.ReadAll(zr)
	return inner, compSeq, compLen, uncompLen, err
}

func TestMySQLClientCompressEndToEnd(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = db.Close() }()

	ctx := context.Background()
	if _, err := db.Exec(ctx, `CREATE TABLE comp_t (id INT PRIMARY KEY, payload TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	longText := strings.Repeat("cobaltdb-compressed-wire-payload-", 4)
	for i := 1; i <= 120; i++ {
		if _, err := db.Exec(ctx, fmt.Sprintf(`INSERT INTO comp_t VALUES (%d, '%s%d')`, i, longText, i)); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}

	srv := NewMySQLServer(db, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	// Negotiate CLIENT_COMPRESS + CLIENT_DEPRECATE_EOF.
	caps := uint32(0x0000a205) | mysqlClientCompress | mysqlClientPluginAuth | mysqlClientDeprecateEOF
	conn := dialHandshakeWithCaps(t, srv.Addr().String(), caps, "", nil)

	// 1. Small uncompressed frame: COM_PING (uncompLen=0) -> OK packet (compSeq=1, uncompLen=0).
	if err := writeCompressedPacket(conn, 0, wrapInnerMySQLPacket(0, []byte{MySQLComPing}), false); err != nil {
		t.Fatalf("write compressed PING: %v", err)
	}
	inner, cseq, _, uncompLen, err := readCompressedPacket(conn)
	if err != nil {
		t.Fatalf("read compressed PING reply: %v", err)
	}
	if cseq != 1 {
		t.Fatalf("PING reply compSeq = %d, want 1", cseq)
	}
	if uncompLen != 0 {
		t.Fatalf("tiny PING OK should be sent uncompressed (uncompLen=0), got %d", uncompLen)
	}
	if len(inner) < 11 || inner[4] != 0x00 {
		t.Fatalf("expected inner OK packet, got %x", inner)
	}

	// 2. Zlib-compressed COM_QUERY returning 120 rows -> server replies with real zlib compression.
	q := append([]byte{MySQLComQuery}, []byte("SELECT id, payload FROM comp_t ORDER BY id ASC")...)
	if err := writeCompressedPacket(conn, 0, wrapInnerMySQLPacket(0, q), true); err != nil {
		t.Fatalf("write compressed SELECT: %v", err)
	}
	inner, cseq, compLen, uncompLen, err := readCompressedPacket(conn)
	if err != nil {
		t.Fatalf("read compressed SELECT reply: %v", err)
	}
	if cseq != 1 {
		t.Fatalf("SELECT reply compSeq = %d, want 1", cseq)
	}
	if uncompLen == 0 || compLen >= uncompLen {
		t.Fatalf("expected real zlib compression on 120-row result: compLen=%d uncompLen=%d", compLen, uncompLen)
	}

	// Parse inner MySQL packets from decompressed stream: 1 col count + 2 col defs + 120 rows + 1 0xfe OK.
	r := bytes.NewReader(inner)
	readInner := func() []byte {
		var h [4]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			t.Fatalf("read inner header: %v", err)
		}
		n := int(h[0]) | int(h[1])<<8 | int(h[2])<<16
		p := make([]byte, n)
		if _, err := io.ReadFull(r, p); err != nil {
			t.Fatalf("read inner payload: %v", err)
		}
		return p
	}
	if cc := readInner(); len(cc) != 1 || cc[0] != 2 {
		t.Fatalf("expected 2 columns, got %x", cc)
	}
	readInner() // col 1
	readInner() // col 2
	rowCount := 0
	for {
		p := readInner()
		if len(p) > 0 && p[0] == 0xfe && len(p) < 9 {
			break
		}
		rowCount++
	}
	if rowCount != 120 {
		t.Fatalf("decoded %d rows from compressed response, want 120", rowCount)
	}

	// 3. Follow-up command after compressed result verifies compSeq resets cleanly.
	if err := writeCompressedPacket(conn, 0, wrapInnerMySQLPacket(0, []byte{MySQLComPing}), false); err != nil {
		t.Fatalf("write second PING: %v", err)
	}
	_, cseq, _, _, err = readCompressedPacket(conn)
	if err != nil {
		t.Fatalf("read second PING reply: %v", err)
	}
	if cseq != 1 {
		t.Fatalf("second PING compSeq = %d, want 1", cseq)
	}
}

func TestCompressedReaderRejectsZipBombAndLengthMismatch(t *testing.T) {
	// Compress 1024 bytes of zeros, then lie in the 7-byte header claiming uncompLen = 16.
	var zbuf bytes.Buffer
	zw := zlib.NewWriter(&zbuf)
	_, _ = zw.Write(make([]byte, 1024))
	_ = zw.Close()

	var frame bytes.Buffer
	var hdr [7]byte
	binary.LittleEndian.PutUint32(hdr[0:4], mysqlPacketLength(zbuf.Len()))
	hdr[3] = 0
	hdr[4] = 16 // forged small uncompressed length (zip bomb)
	frame.Write(hdr[:])
	frame.Write(zbuf.Bytes())

	var seq byte
	cr := &mysqlCompressedReader{
		raw:     bufio.NewReader(&frame),
		compSeq: &seq,
	}
	buf := make([]byte, 32)
	if _, err := cr.Read(buf); err == nil {
		t.Fatal("expected zip-bomb / length-mismatch compressed packet to be rejected")
	}

	// Corrupted zlib bytes must also fail cleanly.
	var badFrame bytes.Buffer
	binary.LittleEndian.PutUint32(hdr[0:4], mysqlPacketLength(8))
	hdr[3] = 0
	hdr[4] = 32
	badFrame.Write(hdr[:])
	badFrame.Write([]byte("not-zlib"))
	cr2 := &mysqlCompressedReader{
		raw:     bufio.NewReader(&badFrame),
		compSeq: &seq,
	}
	if _, err := cr2.Read(buf); err == nil {
		t.Fatal("expected invalid zlib stream to be rejected")
	}
}
