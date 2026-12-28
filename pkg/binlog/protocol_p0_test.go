package binlog

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
)

func TestDecodeSIDBlockHugeIntervalConstantTime(t *testing.T) {
	// A 16-byte interval [1, 1<<50) must decode in O(1) without iterating GNOs.
	var blk bytes.Buffer
	_ = binary.Write(&blk, binary.LittleEndian, uint64(1)) // nSIDs
	blk.Write(uuidBytes("11111111-2222-3333-4444-555555555555"))
	_ = binary.Write(&blk, binary.LittleEndian, uint64(1))       // nIntervals
	_ = binary.Write(&blk, binary.LittleEndian, uint64(1))       // start
	_ = binary.Write(&blk, binary.LittleEndian, uint64(1<<50)+1) // endExcl

	set := NewGTIDSet()
	if err := decodeSIDBlock(blk.Bytes(), set); err != nil {
		t.Fatalf("decodeSIDBlock: %v", err)
	}
	if !set.Contains("11111111-2222-3333-4444-555555555555", 1<<49) {
		t.Fatal("expected huge interval to contain 1<<49")
	}
	if set.Contains("11111111-2222-3333-4444-555555555555", (1<<50)+1) {
		t.Fatal("expected endExcl to be exclusive")
	}
}

func TestListSegmentsRejectsPathTraversal(t *testing.T) {
	dir := t.TempDir()
	idx := filepath.Join(dir, "binlog.index")
	if err := os.WriteFile(idx, []byte("../secret.bin\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := ListSegments(dir, "binlog"); err == nil {
		t.Fatal("expected ListSegments to reject path traversal entry")
	}
}
