package protocol

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func cachingSHA2Answer(password string, nonce []byte) []byte {
	stage1 := sha256.Sum256([]byte(password))
	stage2 := sha256.Sum256(stage1[:])
	h := sha256.New()
	h.Write(stage2[:])
	h.Write(nonce)
	mask := h.Sum(nil)
	for i := range mask {
		mask[i] ^= stage1[i]
	}
	return mask
}

// libmysqlclient sends no answer in its handshake response when the server
// announced another plugin than its own: it names its plugin and waits for
// an AuthSwitchRequest to it. sysbench and other clients defaulting to
// mysql_native_password were refused with 1045 once the server announced
// caching_sha2_password.
func TestMySQLAuthSwitchForDeferredClientAnswer(t *testing.T) {
	const password = "Str0ng-Pass-word!"
	cases := []struct {
		name, announced, client, user, password string
		wantSwitch                              bool
	}{
		{"native client, sha2 announced", mysqlCachingSHA2Password, mysqlNativePassword, "app", password, true},
		{"sha2 client, native announced", mysqlNativePassword, mysqlCachingSHA2Password, "app", password, true},
		// Accounts have passwords, so an empty answer for the announced
		// plugin is a wrong one: refused, not switched.
		{"empty answer, announced plugin", mysqlNativePassword, mysqlNativePassword, "app", password, false},
		{"empty answer, announced sha2", mysqlCachingSHA2Password, mysqlCachingSHA2Password, "app", password, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			edb, err := engine.Open(":memory:", nil)
			if err != nil {
				t.Fatal(err)
			}
			defer edb.Close()
			a := auth.NewAuthenticator()
			defer a.Stop()
			a.Enable()
			if err := a.CreateUser("app", password, true); err != nil {
				t.Fatal(err)
			}
			// The fast path needs the digest a full authentication caches.
			if err := a.VerifyCachingSHA2FullFrom("app", "", password); err != nil {
				t.Fatal(err)
			}
			srv := NewMySQLServer(edb, "8.0.0-test")
			if err := srv.SetAuthPlugin(tc.announced); err != nil {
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

			readTestPacket(t, r) // greeting; the switch carries the nonce again
			resp := make([]byte, 32)
			binary.LittleEndian.PutUint32(resp, mysqlClientPluginAuth|0x00008000|0x00000200)
			resp = append(resp, tc.user...)
			resp = append(resp, 0, 0) // no answer
			resp = append(resp, tc.client...)
			resp = append(resp, 0)
			writeTestPacket(t, conn, resp, 1)

			pkt, seq := readTestPacket(t, r)
			if !tc.wantSwitch {
				if tc.client == mysqlCachingSHA2Password {
					// The fast check fails: full authentication follows.
					if len(pkt) != 2 || pkt[0] != mysqlAuthMoreData || pkt[1] != sha2PerformFullAuth {
						t.Fatalf("packet %x, want perform full authentication", pkt)
					}
				} else if pkt[0] != 0xff {
					t.Fatalf("packet %x (%s), want the answer refused", pkt, pkt)
				}
				return
			}
			if len(pkt) == 0 || pkt[0] != mysqlAuthSwitchHeader {
				t.Fatalf("got packet %x (%s), want an AuthSwitchRequest", pkt, pkt)
			}
			plugin := string(pkt[1 : 1+len(tc.client)])
			if plugin != tc.client || pkt[1+len(tc.client)] != 0 {
				t.Fatalf("switch to %q, want %q", pkt[1:], tc.client)
			}
			nonce := pkt[2+len(tc.client) : 2+len(tc.client)+20]
			answer := nativeAnswer(tc.password, nonce)
			if tc.client == mysqlCachingSHA2Password {
				answer = cachingSHA2Answer(tc.password, nonce)
			}
			writeTestPacket(t, conn, answer, seq+1)
			pkt, _ = readTestPacket(t, r)
			if tc.client == mysqlCachingSHA2Password {
				if len(pkt) != 2 || pkt[0] != mysqlAuthMoreData || pkt[1] != sha2FastAuthSuccess {
					t.Fatalf("packet %x, want fast auth success", pkt)
				}
				pkt, _ = readTestPacket(t, r)
			}
			if pkt[0] != 0x00 {
				t.Fatalf("after the switch: packet %x (%s), want OK", pkt, pkt)
			}
		})
	}
}
