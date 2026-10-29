package protocol

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// coalescingConn holds back its first write and sends it together with the
// second, so the SSL request and the TLS ClientHello arrive in one segment.
type coalescingConn struct {
	net.Conn
	held []byte
	sent bool
}

func (c *coalescingConn) Write(p []byte) (int, error) {
	if !c.sent && c.held == nil {
		c.held = append([]byte(nil), p...)
		return len(p), nil
	}
	if !c.sent {
		c.sent = true
		if _, err := c.Conn.Write(append(c.held, p...)); err != nil {
			return 0, err
		}
		return len(p), nil
	}
	return c.Conn.Write(p)
}

// The server read the SSL request through a buffered reader, then ran the
// TLS handshake on the raw connection: a ClientHello that arrived in the
// same segment as the SSL request was already in the buffer, so the
// handshake waited for bytes that never came and failed after the 10 s
// handshake timeout (MySQL TLS connections hung at random).
func TestMySQLTLSUpgradeWithPipelinedClientHello(t *testing.T) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := NewMySQLServer(edb, "8.0.0-test")
	srv.SetTLSConfig(&tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}, true)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()

	raw, err := net.DialTimeout("tcp", srv.Addr().String(), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(5 * time.Second))
	readTestPacket(t, bufio.NewReader(raw)) // greeting; nothing else is sent before our reply

	conn := &coalescingConn{Conn: raw}
	sslRequest := make([]byte, 32)
	binary.LittleEndian.PutUint32(sslRequest, mysqlClientSSL|0x00008000|0x00000200)
	writeTestPacket(t, conn, sslRequest, 1)                                                          // held back
	tlsConn := tls.Client(conn, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS12}) // #nosec G402 -- test certificate
	start := time.Now()
	if err := tlsConn.Handshake(); err != nil {
		t.Fatalf("TLS handshake after a pipelined SSL request failed after %v: %v", time.Since(start), err)
	}
	resp := make([]byte, 32)
	binary.LittleEndian.PutUint32(resp, 0x00008000|0x00000200)
	resp = append(resp, "admin"...)
	resp = append(resp, 0, 0)
	writeTestPacket(t, tlsConn, resp, 2)
	ok, _ := readTestPacket(t, bufio.NewReader(tlsConn))
	if ok[0] != 0x00 {
		t.Fatalf("after TLS: packet %x, want OK", ok)
	}
}
