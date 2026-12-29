package protocol

import (
	"bufio"
	"crypto/sha1" // #nosec G505 -- computing a mysql_native_password answer
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func readTestPacket(t *testing.T, r *bufio.Reader) ([]byte, byte) {
	t.Helper()
	header := make([]byte, 4)
	if _, err := io.ReadFull(r, header); err != nil {
		t.Fatal(err)
	}
	n := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		t.Fatal(err)
	}
	return payload, header[3]
}

func writeTestPacket(t *testing.T, w io.Writer, payload []byte, seq byte) {
	t.Helper()
	header := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), seq}
	if _, err := w.Write(append(header, payload...)); err != nil {
		t.Fatal(err)
	}
}

func nativeAnswer(password string, nonce []byte) []byte {
	stage1 := sha1.Sum([]byte(password))
	stage2 := sha1.Sum(stage1[:])
	h := sha1.New()
	h.Write(nonce)
	h.Write(stage2[:])
	mask := h.Sum(nil)
	for i := range mask {
		mask[i] ^= stage1[i]
	}
	return mask
}

// A client answering the handshake with an auth plugin the server does not
// implement used to be checked as mysql_native_password and refused; it is
// now sent an AuthSwitchRequest for the announced plugin.
func TestMySQLAuthSwitchForUnknownClientPlugin(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	if err := a.CreateUser("app", "Str0ng-Pass-word!", true); err != nil {
		t.Fatal(err)
	}
	srv := NewMySQLServer(edb, "8.0.0-test")
	if got := srv.announcedAuthPlugin(); got != mysqlCachingSHA2Password {
		t.Fatalf("default announcedAuthPlugin = %q, want %q", got, mysqlCachingSHA2Password)
	}
	if err := srv.SetAuthPlugin(mysqlNativePassword); err != nil {
		t.Fatal(err)
	}
	srv.SetAuthenticator(a)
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

	greeting, _ := readTestPacket(t, r)
	// nonce: 8 bytes after version and connection id, 12 more after the
	// fixed fields.
	pos := 1
	for greeting[pos] != 0 {
		pos++
	}
	pos += 1 + 4
	nonce := append([]byte(nil), greeting[pos:pos+8]...)
	pos += 8 + 1 + 2 + 1 + 2 + 2 + 1 + 10
	nonce = append(nonce, greeting[pos:pos+12]...)

	resp := make([]byte, 32)
	binary.LittleEndian.PutUint32(resp, mysqlClientPluginAuth|0x00008000|0x00000200) // PLUGIN_AUTH, SECURE_CONNECTION, PROTOCOL_41
	resp = append(resp, "app"...)
	resp = append(resp, 0, 4, 1, 2, 3, 4) // 4-byte answer for the "dialog" plugin
	resp = append(resp, "dialog"...)
	resp = append(resp, 0)
	writeTestPacket(t, conn, resp, 1)

	sw, seq := readTestPacket(t, r)
	if len(sw) == 0 || sw[0] != mysqlAuthSwitchHeader {
		t.Fatalf("got packet %x, want an AuthSwitchRequest", sw)
	}
	plugin := string(sw[1 : 1+len(mysqlNativePassword)])
	if plugin != mysqlNativePassword {
		t.Fatalf("switch to %q", plugin)
	}
	switchNonce := sw[2+len(mysqlNativePassword) : 2+len(mysqlNativePassword)+20]
	writeTestPacket(t, conn, nativeAnswer("Str0ng-Pass-word!", switchNonce), seq+1)
	ok, _ := readTestPacket(t, r)
	if ok[0] != 0x00 {
		t.Fatalf("after the switch: packet %x (%s), want OK", ok, ok)
	}
}
