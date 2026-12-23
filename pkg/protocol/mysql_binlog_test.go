package protocol

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/binlog"
)

func TestMySQLBinlogCommands(t *testing.T) {
	dir := t.TempDir()
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	w, err := binlog.OpenWriter(binlog.Config{
		Dir:        dir,
		ServerID:   1,
		ServerUUID: uuid,
	})
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Unix(1700000400, 0).UTC()
	if _, err := w.WriteXID(1, ts); err != nil {
		t.Fatal(err)
	}
	if _, err := w.WriteXID(2, ts); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	readOne := func(r io.Reader) (byte, []byte) {
		t.Helper()
		var hdr [4]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			t.Fatalf("read packet header: %v", err)
		}
		n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err != nil {
			t.Fatalf("read packet body: %v", err)
		}
		return hdr[3], buf
	}

	srv := &MySQLServer{}

	// 1. COM_REGISTER_REPLICA succeeds with OK packet.
	var reg bytes.Buffer
	_ = binary.Write(&reg, binary.LittleEndian, uint32(7))
	for _, s := range []string{"r1", "repl", "pw"} {
		reg.WriteByte(byte(len(s)))
		reg.WriteString(s)
	}
	_ = binary.Write(&reg, binary.LittleEndian, uint16(3306))
	_ = binary.Write(&reg, binary.LittleEndian, uint32(0))
	_ = binary.Write(&reg, binary.LittleEndian, uint32(1))

	sc, cc := net.Pipe()
	client := &MySQLClient{conn: sc, server: srv}
	errCh := make(chan error, 1)
	go func() {
		errCh <- client.handleRegisterReplica(reg.Bytes())
	}()
	_, body := readOne(cc)
	if len(body) == 0 || body[0] != 0x00 {
		t.Fatalf("COM_REGISTER_REPLICA response header = %x, want 0x00", body)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("handleRegisterReplica: %v", err)
	}
	_ = sc.Close()
	_ = cc.Close()

	// 2. COM_BINLOG_DUMP_GTID without configured binlog dir returns error 1236.
	var dump bytes.Buffer
	_ = binary.Write(&dump, binary.LittleEndian, uint16(0)) // flags
	_ = binary.Write(&dump, binary.LittleEndian, uint32(7)) // server_id
	_ = binary.Write(&dump, binary.LittleEndian, uint32(0)) // filename len
	_ = binary.Write(&dump, binary.LittleEndian, uint64(4)) // position

	sc, cc = net.Pipe()
	client = &MySQLClient{conn: sc, server: srv}
	go func() {
		errCh <- client.handleBinlogDumpGTID(dump.Bytes())
	}()
	_, body = readOne(cc)
	if len(body) < 3 || body[0] != 0xff || binary.LittleEndian.Uint16(body[1:3]) != 1236 {
		t.Fatalf("expected MySQL error 1236, got %x", body)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("handleBinlogDumpGTID (disabled): %v", err)
	}
	_ = sc.Close()
	_ = cc.Close()

	// 3. Configure binlog dir and stream events skipping GTID 1.
	srv.SetBinlogDir(dir)
	var sid bytes.Buffer
	_ = binary.Write(&sid, binary.LittleEndian, uint64(1))
	u := [16]byte{0x3e, 0x11, 0xfa, 0x47, 0x71, 0xca, 0x11, 0xe1, 0x9e, 0x33, 0xc8, 0x0a, 0xa9, 0x42, 0x95, 0x62}
	sid.Write(u[:])
	_ = binary.Write(&sid, binary.LittleEndian, uint64(1))
	_ = binary.Write(&sid, binary.LittleEndian, uint64(1)) // start inclusive
	_ = binary.Write(&sid, binary.LittleEndian, uint64(2)) // end exclusive -> skip GNO 1
	_ = binary.Write(&dump, binary.LittleEndian, uint32(sid.Len()))
	dump.Write(sid.Bytes())

	sc, cc = net.Pipe()
	client = &MySQLClient{conn: sc, server: srv}
	go func() {
		errCh <- client.handleBinlogDumpGTID(dump.Bytes())
	}()
	var streamed []uint8
	for {
		_, body = readOne(cc)
		if body[0] == 0xfe {
			break
		}
		if body[0] != 0x00 || len(body) < 1+binlog.EventHeaderLen {
			t.Fatalf("unexpected streamed packet: %x", body)
		}
		streamed = append(streamed, body[1+4])
	}
	if err := <-errCh; err != nil {
		t.Fatalf("handleBinlogDumpGTID (enabled): %v", err)
	}
	_ = sc.Close()
	_ = cc.Close()

	// Expect FORMAT_DESCRIPTION_EVENT + GTID_LOG_EVENT(2) + XID_EVENT(2).
	if len(streamed) != 3 || streamed[0] != binlog.EventFormatDescription || streamed[1] != binlog.EventGTIDLog || streamed[2] != binlog.EventXID {
		t.Fatalf("streamed event types = %v, want [15 33 16]", streamed)
	}

	// 4. Live DDL hook appends GTID_LOG_EVENT + QUERY_EVENT to attached Writer.
	bw, err := binlog.OpenWriter(binlog.Config{Dir: dir, ServerID: 1, ServerUUID: uuid})
	if err != nil {
		t.Fatal(err)
	}
	srv.SetBinlogWriter(bw)
	ddlClient := &MySQLClient{server: srv}
	ddlClient.recordBinlogStatement("SELECT 1", 0)                      // ignored
	ddlClient.recordBinlogStatement("UPDATE live_t SET id = 2", 0)      // no-op DML ignored
	ddlClient.recordBinlogStatement("CREATE TABLE live_t (id INT)", 0)  // DDL recorded (GNO 3)
	ddlClient.recordBinlogStatement("INSERT INTO live_t VALUES (1)", 1) // DML recorded (GNO 4)
	ddlClient.recordBinlogStatement("UPDATE live_t SET id = 2", 1)      // DML recorded (GNO 5)
	ddlClient.recordBinlogStatement("DELETE FROM live_t", 1)            // DML recorded (GNO 6)
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}
	if got := bw.ExecutedGTIDs(); got != uuid+":1-6" {
		t.Fatalf("after live DDL/DML hook ExecutedGTIDs() = %q, want %s:1-6", got, uuid)
	}

	// 5. SHOW BINARY LOG STATUS / SHOW BINARY LOGS serve live metadata.
	bw2, err := binlog.OpenWriter(binlog.Config{Dir: dir, ServerID: 1, ServerUUID: uuid})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = bw2.Close() }()
	srv.SetBinlogWriter(bw2)
	srv.SetBinlogDir(dir)

	sc, cc = net.Pipe()
	showClient := &MySQLClient{conn: sc, server: srv}
	go func() {
		handled, qerr := showClient.handleBinlogShow("SHOW BINARY LOG STATUS")
		if !handled {
			errCh <- io.ErrUnexpectedEOF
			return
		}
		errCh <- qerr
	}()
	// Drain column count, 5 column defs, EOF, 1 row, EOF.
	for i := 0; i < 9; i++ {
		_, _ = readOne(cc)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("SHOW BINARY LOG STATUS: %v", err)
	}
	_ = sc.Close()
	_ = cc.Close()

	// 6. FLUSH BINARY LOGS rotates the active segment.
	beforeFile := bw2.CurrentFile()
	sc, cc = net.Pipe()
	flushClient := &MySQLClient{conn: sc, server: srv}
	go func() {
		handled, qerr := flushClient.handleBinlogShow("FLUSH BINARY LOGS")
		if !handled {
			errCh <- io.ErrUnexpectedEOF
			return
		}
		errCh <- qerr
	}()
	_, body = readOne(cc)
	if len(body) == 0 || body[0] != 0x00 {
		t.Fatalf("FLUSH BINARY LOGS response header = %x, want 0x00", body)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("FLUSH BINARY LOGS: %v", err)
	}
	_ = sc.Close()
	_ = cc.Close()
	if afterFile := bw2.CurrentFile(); afterFile == beforeFile {
		t.Fatalf("FLUSH BINARY LOGS did not rotate segment (still %q)", afterFile)
	}
}
