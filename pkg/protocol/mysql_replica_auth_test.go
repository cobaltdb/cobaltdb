package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	_ "github.com/go-sql-driver/mysql"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/binlog"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestBinlogAndReplicaRequireAdminPrivilege(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "auth_repl.db")
	binlogDir := filepath.Join(dir, "binlog")

	edb, err := engine.Open(dbPath, nil)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() { _ = edb.Close() }()

	bw, err := binlog.OpenWriter(binlog.Config{
		Dir:        binlogDir,
		BaseName:   "binlog",
		ServerID:   1,
		ServerUUID: edb.ServerUUID(),
	})
	if err != nil {
		t.Fatalf("OpenWriter: %v", err)
	}
	defer func() { _ = bw.Close() }()

	authenticator := auth.NewAuthenticator()
	authenticator.Enable()
	if err := authenticator.CreateUser("admin", "AdminPass!1", true); err != nil {
		t.Fatalf("CreateUser admin: %v", err)
	}
	if err := authenticator.CreateUser("reader", "ReaderPass!1", false); err != nil {
		t.Fatalf("CreateUser reader: %v", err)
	}

	srv := NewMySQLServer(edb, "8.4.6-CobaltDB")
	srv.SetAuthenticator(authenticator)
	srv.SetBinlogDir(binlogDir)
	srv.SetBinlogWriter(bw)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = srv.Close() }()

	ctx := context.Background()

	// Unprivileged user must be refused with MySQL error 1227 on all replication/binlog ops.
	readerDB, err := sql.Open("mysql", fmt.Sprintf("reader:ReaderPass!1@tcp(%s)/app?tls=false&allowNativePasswords=true", srv.Addr().String()))
	if err != nil {
		t.Fatalf("sql.Open reader: %v", err)
	}
	defer func() { _ = readerDB.Close() }()

	for _, stmt := range []string{
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=3306, SOURCE_USER='root'",
		"START REPLICA",
		"STOP REPLICA",
		"RESET REPLICA",
		"SHOW REPLICA STATUS",
		"SHOW BINARY LOG STATUS",
		"SHOW BINARY LOGS",
		"FLUSH BINARY LOGS",
	} {
		_, err := readerDB.ExecContext(ctx, stmt)
		if err == nil || !strings.Contains(err.Error(), "1227") {
			t.Errorf("unprivileged %q: err=%v, want MySQL error 1227", stmt, err)
		}
	}

	// Unprivileged user must also be refused on COM_REGISTER_REPLICA / COM_BINLOG_DUMP_GTID.
	err = binlog.PullBinlogGTID(ctx, binlog.ReplicaClientConfig{
		Address:  srv.Addr().String(),
		Username: "reader",
		Password: "ReaderPass!1",
		ServerID: 99,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "1227") {
		t.Errorf("unprivileged PullBinlogGTID: err=%v, want MySQL error 1227", err)
	}

	// Admin user must succeed on replication/binlog commands.
	adminDB, err := sql.Open("mysql", fmt.Sprintf("admin:AdminPass!1@tcp(%s)/app?tls=false&allowNativePasswords=true", srv.Addr().String()))
	if err != nil {
		t.Fatalf("sql.Open admin: %v", err)
	}
	defer func() { _ = adminDB.Close() }()

	for _, stmt := range []string{
		"SHOW BINARY LOG STATUS",
		"SHOW BINARY LOGS",
		"FLUSH BINARY LOGS",
		"CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PORT=3306, SOURCE_USER='root'",
		"SHOW REPLICA STATUS",
		"RESET REPLICA ALL",
	} {
		if _, err := adminDB.ExecContext(ctx, stmt); err != nil {
			t.Errorf("admin %q failed: %v", stmt, err)
		}
	}
}

func TestParseReplicationOptionsEscapesAndRedaction(t *testing.T) {
	opts, err := parseReplicationOptions("SOURCE_HOST='127.0.0.1', SOURCE_PASSWORD='a''b,c\\'d', SOURCE_PORT=3307")
	if err != nil {
		t.Fatalf("parseReplicationOptions: %v", err)
	}
	if opts["SOURCE_HOST"] != "127.0.0.1" {
		t.Errorf("SOURCE_HOST = %q", opts["SOURCE_HOST"])
	}
	if opts["SOURCE_PASSWORD"] != "a'b,c'd" {
		t.Errorf("SOURCE_PASSWORD = %q, want %q", opts["SOURCE_PASSWORD"], "a'b,c'd")
	}
	if opts["SOURCE_PORT"] != "3307" {
		t.Errorf("SOURCE_PORT = %q", opts["SOURCE_PORT"])
	}

	raw := "CHANGE REPLICATION SOURCE TO SOURCE_HOST='127.0.0.1', SOURCE_PASSWORD='SuperSecret,Password''1', SOURCE_USER='repl'"
	redacted := redactReplicationPassword(raw)
	if strings.Contains(redacted, "SuperSecret") {
		t.Fatalf("password leaked in redacted audit string: %q", redacted)
	}
	if !strings.Contains(redacted, "SOURCE_PASSWORD='***'") {
		t.Fatalf("expected masked password in %q", redacted)
	}
}
