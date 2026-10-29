package protocol

import "testing"

// COM_SET_OPTION turns multi-statements on and off; mysqli's multi_query
// sends it instead of asking at connect, and it was an unsupported command.
func TestComSetOption(t *testing.T) {
	client, conn := newTestClient(nil)
	send := func(option ...byte) byte {
		t.Helper()
		payload := append([]byte{MySQLComSetOption}, option...)
		conn.readBuf.Write([]byte{byte(len(payload)), 0, 0, 0})
		conn.readBuf.Write(payload)
		conn.writeBuf.Reset()
		if err := client.handleCommand(); err != nil {
			t.Fatal(err)
		}
		out := conn.writeBuf.Bytes()
		if len(out) < 5 {
			t.Fatalf("no reply: %x", out)
		}
		return out[4]
	}
	if got := send(0, 0); got != 0xfe || client.capabilities&mysqlClientMultiStatements == 0 {
		t.Errorf("MULTI_STATEMENTS_ON: reply %#x, capabilities %#x", got, client.capabilities)
	}
	if got := send(1, 0); got != 0xfe || client.capabilities&mysqlClientMultiStatements != 0 {
		t.Errorf("MULTI_STATEMENTS_OFF: reply %#x, capabilities %#x", got, client.capabilities)
	}
	if got := send(9, 0); got != 0xff {
		t.Errorf("unknown option: reply %#x, want an error", got)
	}
}
