package binlog

import (
	"bytes"
	"encoding/binary"
	"testing"
)

func TestDecodeRegisterReplica(t *testing.T) {
	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, uint32(7))
	for _, s := range []string{"replica-1", "repl", "secret"} {
		b.WriteByte(byte(len(s)))
		b.WriteString(s)
	}
	_ = binary.Write(&b, binary.LittleEndian, uint16(3306))
	_ = binary.Write(&b, binary.LittleEndian, uint32(0))
	_ = binary.Write(&b, binary.LittleEndian, uint32(1))

	req, err := DecodeRegisterReplica(b.Bytes())
	if err != nil {
		t.Fatalf("DecodeRegisterReplica: %v", err)
	}
	if req.ServerID != 7 || req.Hostname != "replica-1" || req.Username != "repl" || req.Port != 3306 || req.MasterID != 1 {
		t.Fatalf("unexpected request: %+v", req)
	}
}

func TestDecodeBinlogDumpGTID(t *testing.T) {
	const uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	var sid bytes.Buffer
	_ = binary.Write(&sid, binary.LittleEndian, uint64(1)) // 1 SID
	sid.Write(uuidBytes(uuid))
	_ = binary.Write(&sid, binary.LittleEndian, uint64(1)) // 1 interval
	_ = binary.Write(&sid, binary.LittleEndian, uint64(1)) // start (inclusive)
	_ = binary.Write(&sid, binary.LittleEndian, uint64(4)) // end (exclusive) -> 1-3

	var b bytes.Buffer
	_ = binary.Write(&b, binary.LittleEndian, uint16(0)) // flags
	_ = binary.Write(&b, binary.LittleEndian, uint32(9)) // server_id
	_ = binary.Write(&b, binary.LittleEndian, uint32(0)) // filename len
	_ = binary.Write(&b, binary.LittleEndian, uint64(4)) // position
	_ = binary.Write(&b, binary.LittleEndian, uint32(sid.Len()))
	b.Write(sid.Bytes())

	req, err := DecodeBinlogDumpGTID(b.Bytes())
	if err != nil {
		t.Fatalf("DecodeBinlogDumpGTID: %v", err)
	}
	if req.ServerID != 9 || req.Position != 4 || req.GTIDSet.String() != uuid+":1-3" {
		t.Fatalf("unexpected dump request: %+v (gtids=%q)", req, req.GTIDSet.String())
	}
}
