package protocol

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/query"
)

func TestSelectDatabaseEnforcesPrivilegeBeforeLookup(t *testing.T) {
	dir := t.TempDir()
	defDB, err := engine.Open(filepath.Join(dir, "default.cdb"), &engine.Options{InMemory: true})
	if err != nil {
		t.Fatalf("open default db: %v", err)
	}
	defer defDB.Close()

	dbs, err := NewDatabases(defDB, filepath.Join(dir, "dbs"), func(p string) (*engine.DB, error) {
		return engine.Open(p, nil)
	})
	if err != nil {
		t.Fatalf("NewDatabases: %v", err)
	}
	defer dbs.Close()

	if err := dbs.Create("tenant_a"); err != nil {
		t.Fatalf("create tenant_a: %v", err)
	}
	if err := dbs.Create("tenant_b"); err != nil {
		t.Fatalf("create tenant_b: %v", err)
	}

	a := auth.NewAuthenticator()
	a.Enable()
	if err := a.CreateUser("alice", "AlicePass123!", false); err != nil {
		t.Fatalf("CreateUser alice: %v", err)
	}
	if err := a.GrantPermission("alice", "tenant_a", "", []string{"SELECT"}); err != nil {
		t.Fatalf("GrantPermission: %v", err)
	}

	srv := NewMySQLServer(defDB, "8.4.0")
	srv.SetDatabases(dbs)
	srv.SetAuthenticator(a)

	client := &MySQLClient{server: srv, username: "alice", ctx: context.Background()}

	// Authorized database succeeds.
	if err := client.selectDatabase("tenant_a"); err != nil {
		t.Fatalf("expected alice to select tenant_a, got %v", err)
	}

	// information_schema is never refused with 1044 (multi-db lookup may still
	// report 1049 if not registered, whereas single-db mode selects it).
	if err := client.selectDatabase("information_schema"); err != nil {
		var ce *mysqlCodeError
		if errors.As(err, &ce) && ce.code == 1044 {
			t.Fatalf("information_schema must not return 1044: %v", err)
		}
	}

	// Unauthorized existing database returns 1044 (not 1049).
	err = client.selectDatabase("tenant_b")
	var ce *mysqlCodeError
	if !errors.As(err, &ce) || ce.code != 1044 {
		t.Fatalf("expected 1044 for unauthorized existing db tenant_b, got %v", err)
	}

	// Unauthorized non-existent database ALSO returns 1044 (no 1049 existence oracle).
	err = client.selectDatabase("does_not_exist")
	ce = nil
	if !errors.As(err, &ce) || ce.code != 1044 {
		t.Fatalf("expected 1044 for unauthorized non-existent db, got %v", err)
	}
}

func TestLocalInfileServerDisableAndSizeLimit(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{InMemory: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(context.Background(), "CREATE TABLE items (id INT, name VARCHAR(64))"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	srv := NewMySQLServer(db, "8.4.0")
	srv.SetLocalInfileEnabled(false)

	serverConn, peerConn := net.Pipe()
	client := &MySQLClient{
		server:       srv,
		conn:         serverConn,
		reader:       bufio.NewReader(serverConn),
		ctx:          context.Background(),
		capabilities: mysqlClientLocalFiles,
	}
	ld := &query.LoadDataStmt{Local: true, File: "test.csv", Table: "items"}
	readPacket := func(r io.Reader) []byte {
		hdr := make([]byte, 4)
		if _, err := io.ReadFull(r, hdr); err != nil {
			return nil
		}
		pktLen := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
		body := make([]byte, pktLen)
		if _, err := io.ReadFull(r, body); err != nil {
			return nil
		}
		return body
	}

	readDone := make(chan []byte, 1)
	go func() {
		readDone <- readPacket(peerConn)
	}()
	if err := client.handleLoadDataLocal("LOAD DATA LOCAL INFILE 'test.csv' INTO TABLE items", ld); err != nil {
		t.Fatalf("handleLoadDataLocal disabled: %v", err)
	}
	pkt := <-readDone
	_ = serverConn.Close()
	_ = peerConn.Close()
	if !bytes.Contains(pkt, []byte("Loading local data is disabled")) {
		t.Fatalf("expected 3948 disabled error packet, got %q", pkt)
	}

	// Re-enable with a strict 10-byte limit and stream a 21-byte payload.
	srv.SetLocalInfileEnabled(true)
	srv.SetMaxLocalInfileBytes(10)

	serverConn2, peerConn2 := net.Pipe()
	defer serverConn2.Close()
	defer peerConn2.Close()

	respCh := make(chan []byte, 1)
	go func() {
		// 1. Read server's 0xFB LOCAL INFILE request packet.
		_ = readPacket(peerConn2)

		// 2. Send 21-byte payload packet + terminating empty packet.
		payload := []byte("1,abcdefghijklmnopqr\n")
		var wire bytes.Buffer
		wire.Write([]byte{byte(len(payload)), 0, 0, 2})
		wire.Write(payload)
		wire.Write([]byte{0, 0, 0, 3})
		_, _ = peerConn2.Write(wire.Bytes())

		// 3. Read server's error response packet.
		respCh <- readPacket(peerConn2)
	}()

	client2 := &MySQLClient{
		server:       srv,
		conn:         serverConn2,
		reader:       bufio.NewReader(serverConn2),
		ctx:          context.Background(),
		capabilities: mysqlClientLocalFiles,
	}
	if err := client2.handleLoadDataLocal("LOAD DATA LOCAL INFILE 'test.csv' INTO TABLE items FIELDS TERMINATED BY ','", ld); err != nil {
		t.Fatalf("handleLoadDataLocal size limit returned transport error: %v", err)
	}
	resp := <-respCh
	if !strings.Contains(string(resp), "max_local_infile_bytes") {
		t.Fatalf("expected max_local_infile_bytes error packet, got %q", resp)
	}
}

func TestChangeReplicationSourceRejectsSilentSSLDowngrade(t *testing.T) {
	db, err := engine.Open(":memory:", &engine.Options{InMemory: true})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	srv := NewMySQLServer(db, "8.4.0")

	runSQL := func(sql string) []byte {
		serverConn, peerConn := net.Pipe()
		defer serverConn.Close()
		defer peerConn.Close()

		respCh := make(chan []byte, 1)
		go func() {
			hdr := make([]byte, 4)
			if _, err := io.ReadFull(peerConn, hdr); err != nil {
				respCh <- nil
				return
			}
			n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
			body := make([]byte, n)
			if _, err := io.ReadFull(peerConn, body); err != nil {
				respCh <- nil
				return
			}
			respCh <- body
		}()

		client := &MySQLClient{
			server: srv,
			conn:   serverConn,
			reader: bufio.NewReader(serverConn),
			ctx:    context.Background(),
		}
		handled, err := client.handleReplicaSQL(sql)
		if !handled || err != nil {
			t.Fatalf("handleReplicaSQL(%q): handled=%v err=%v", sql, handled, err)
		}
		return <-respCh
	}

	// SOURCE_SSL = 1 is now accepted as a valid TLS replication configuration,
	// while invalid boolean values are rejected with 1210.
	pkt := runSQL("CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=3306, SOURCE_SSL=1")
	if len(pkt) == 0 || pkt[0] != 0x00 {
		t.Fatalf("expected OK packet for SOURCE_SSL=1, got %q", pkt)
	}
	if !srv.getReplicaState().sourceSSL {
		t.Fatal("expected replica state sourceSSL=true after SOURCE_SSL=1")
	}

	pkt = runSQL("CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=3306, SOURCE_SSL=maybe")
	if !strings.Contains(string(pkt), "Invalid SOURCE_SSL value") {
		t.Fatalf("expected 1210 invalid value for SOURCE_SSL=maybe, got %q", pkt)
	}

	// SOURCE_SSL = 0 disables TLS.
	pkt = runSQL("CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=3306, SOURCE_SSL=0")
	if len(pkt) == 0 || pkt[0] != 0x00 {
		t.Fatalf("expected OK packet for SOURCE_SSL=0, got %q", pkt)
	}
	if srv.getReplicaState().sourceSSL {
		t.Fatal("expected replica state sourceSSL=false after SOURCE_SSL=0")
	}
}
