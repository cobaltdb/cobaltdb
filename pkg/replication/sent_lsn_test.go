package replication

import (
	"bufio"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"
)

// The master sent every entry a slave had not acknowledged on each tick,
// so a slave busy applying a backlog received it again and again until
// the master's write deadline dropped it. Entries in flight are sent once
// (SlaveConnection.SentLSN), and a backlog goes in frames of a bounded
// size.
func TestMasterSendsInFlightEntriesOnce(t *testing.T) {
	m := NewManager(&Config{Role: RoleMaster, Mode: ModeAsync})
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	slave := &SlaveConnection{ID: "s", Conn: server, Writer: bufio.NewWriter(server), LastPing: time.Now()}
	m.slaves = map[string]*SlaveConnection{"s": slave}
	for i := 0; i < 3; i++ {
		if err := m.ReplicateWALEntry([]byte{'{', byte('a' + i), '}'}); err != nil {
			t.Fatal(err)
		}
	}
	frames := make(chan int, 16)
	go func() {
		r := bufio.NewReader(client)
		for {
			var n uint32
			if err := binary.Read(r, binary.BigEndian, &n); err != nil {
				close(frames)
				return
			}
			if _, err := io.CopyN(io.Discard, r, int64(n)); err != nil {
				close(frames)
				return
			}
			frames <- int(n)
		}
	}()
	m.replicateWAL()
	m.replicateWAL() // nothing acknowledged, nothing new: nothing sent
	if err := m.ReplicateWALEntry([]byte("{d}")); err != nil {
		t.Fatal(err)
	}
	m.replicateWAL() // only the new entry
	got := 0
	timeout := time.After(2 * time.Second)
	for got < 2 {
		select {
		case <-frames:
			got++
		case <-timeout:
			t.Fatalf("got %d frames, want 2", got)
		}
	}
	select {
	case <-frames:
		t.Fatal("an in-flight entry was sent again")
	case <-time.After(200 * time.Millisecond):
	}
	if slave.SentLSN != 4 {
		t.Errorf("SentLSN = %d, want 4", slave.SentLSN)
	}

	big := make([]*WALEntry, 5)
	for i := range big {
		big[i] = &WALEntry{LSN: uint64(i + 1), Data: make([]byte, 3<<20)}
	}
	if n := len(limitWALBatch(big, maxWALSendBytes)); n != 2 {
		t.Errorf("limitWALBatch kept %d entries of 3 MiB under 8 MiB, want 2", n)
	}
	if n := len(limitWALBatch(big[:1], 1)); n != 1 {
		t.Errorf("limitWALBatch must keep one oversized entry, kept %d", n)
	}
}
