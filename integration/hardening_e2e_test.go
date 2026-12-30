package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

func TestHardeningE2EOverMySQLWire(t *testing.T) {
	dir := t.TempDir()
	edb, err := engine.Open(filepath.Join(dir, "default.cdb"), nil)
	if err != nil {
		t.Fatalf("open default db: %v", err)
	}
	defer edb.Close()

	dbs, err := protocol.NewDatabases(edb, filepath.Join(dir, "dbs"), func(p string) (*engine.DB, error) {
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
	if err := a.CreateUser("admin", "Admin-Pass-123!", true); err != nil {
		t.Fatalf("create admin: %v", err)
	}
	if err := a.CreateUser("alice", "Alice-Pass-123!", false); err != nil {
		t.Fatalf("create alice: %v", err)
	}
	if err := a.GrantPermission("alice", "tenant_a", "", []string{"SELECT", "INSERT", "CREATE"}); err != nil {
		t.Fatalf("grant alice: %v", err)
	}

	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	srv.SetDatabases(dbs)
	srv.SetAuthenticator(a)
	srv.SetAllowCleartextAuth(true)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Multi-database 1044 enforcement over real MySQL wire.
	t.Run("MultiDatabasePrivilege1044", func(t *testing.T) {
		aliceDB, err := sql.Open("mysql", fmt.Sprintf("alice:Alice-Pass-123!@tcp(%s)/tenant_a?allowNativePasswords=true&timeout=3s", srv.Addr()))
		if err != nil {
			t.Fatalf("sql.Open alice: %v", err)
		}
		defer aliceDB.Close()

		if _, err := aliceDB.ExecContext(ctx, "CREATE TABLE t_a (id INT PRIMARY KEY, v VARCHAR(32))"); err != nil {
			t.Fatalf("alice create table in tenant_a: %v", err)
		}

		// USE tenant_b (exists) and USE ghost_db (does not exist) must both return 1044.
		for _, target := range []string{"tenant_b", "ghost_db"} {
			_, err := aliceDB.ExecContext(ctx, "USE "+target)
			var me *mysql.MySQLError
			if !errors.As(err, &me) || me.Number != 1044 {
				t.Fatalf("USE %s: expected MySQL 1044, got %v", target, err)
			}
		}
	})

	// 2. SET PASSWORD ... REPLACE verification over real MySQL wire.
	t.Run("SetPasswordReplaceVerification", func(t *testing.T) {
		aliceDB, err := sql.Open("mysql", fmt.Sprintf("alice:Alice-Pass-123!@tcp(%s)/tenant_a?allowNativePasswords=true&timeout=3s", srv.Addr()))
		if err != nil {
			t.Fatalf("sql.Open alice: %v", err)
		}
		defer aliceDB.Close()

		if _, err := aliceDB.ExecContext(ctx, "SET PASSWORD = 'Alice-New-456!' REPLACE 'Wrong-Old-Pass!'"); err == nil {
			t.Fatal("expected SET PASSWORD with wrong REPLACE to fail")
		}
		if _, err := aliceDB.ExecContext(ctx, "SET PASSWORD = 'Alice-New-456!' REPLACE 'Alice-Pass-123!'"); err != nil {
			t.Fatalf("expected SET PASSWORD with matching REPLACE to succeed, got %v", err)
		}

		// Reconnect with new password must succeed.
		aliceNew, err := sql.Open("mysql", fmt.Sprintf("alice:Alice-New-456!@tcp(%s)/tenant_a?allowNativePasswords=true&timeout=3s", srv.Addr()))
		if err != nil {
			t.Fatalf("sql.Open alice new: %v", err)
		}
		defer aliceNew.Close()
		if err := aliceNew.PingContext(ctx); err != nil {
			t.Fatalf("ping with new password failed: %v", err)
		}
	})

	// 3. LOAD DATA LOCAL INFILE server disable (3948) and byte cap over real MySQL wire.
	t.Run("LocalInfileDisableAndByteCap", func(t *testing.T) {
		csvPath := filepath.Join(dir, "items.csv")
		if err := os.WriteFile(csvPath, []byte("1,alpha_long_payload_value\n2,beta_long_payload_value\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		mysql.RegisterLocalFile(csvPath)
		defer mysql.DeregisterLocalFile(csvPath)

		adminDB, err := sql.Open("mysql", fmt.Sprintf("admin:Admin-Pass-123!@tcp(%s)/?allowNativePasswords=true&timeout=3s", srv.Addr()))
		if err != nil {
			t.Fatalf("sql.Open admin: %v", err)
		}
		defer adminDB.Close()
		if _, err := adminDB.ExecContext(ctx, "CREATE TABLE ld_hardening (id INT PRIMARY KEY, name VARCHAR(64))"); err != nil {
			t.Fatalf("create table: %v", err)
		}

		srv.SetLocalInfileEnabled(false)
		_, err = adminDB.ExecContext(ctx, "LOAD DATA LOCAL INFILE '"+csvPath+"' INTO TABLE ld_hardening FIELDS TERMINATED BY ','")
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 3948 {
			t.Fatalf("expected MySQL 3948 when local-infile disabled, got %v", err)
		}

		srv.SetLocalInfileEnabled(true)
		srv.SetMaxLocalInfileBytes(16)
		_, err = adminDB.ExecContext(ctx, "LOAD DATA LOCAL INFILE '"+csvPath+"' INTO TABLE ld_hardening FIELDS TERMINATED BY ','")
		if err == nil || !strings.Contains(err.Error(), "max_local_infile_bytes") {
			t.Fatalf("expected max_local_infile_bytes error, got %v", err)
		}

		// Connection stays healthy after capped transfer.
		var one int
		if err := adminDB.QueryRowContext(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
			t.Fatalf("connection unusable after capped LOCAL INFILE: err=%v one=%d", err, one)
		}
	})

	// 4. CHANGE REPLICATION SOURCE TO ... SOURCE_SSL=1 refuses cleartext downgrade when primary lacks TLS.
	t.Run("ChangeReplicationSourceSSL1RefusesNonTLSPrimary", func(t *testing.T) {
		adminDB, err := sql.Open("mysql", fmt.Sprintf("admin:Admin-Pass-123!@tcp(%s)/?allowNativePasswords=true&timeout=3s", srv.Addr()))
		if err != nil {
			t.Fatalf("sql.Open admin: %v", err)
		}
		defer adminDB.Close()

		// Configure SOURCE_SSL=1 pointing at this non-TLS server.
		host, portStr, _ := strings.Cut(srv.Addr().String(), ":")
		if _, err := adminDB.ExecContext(ctx, fmt.Sprintf(
			"CHANGE REPLICATION SOURCE TO SOURCE_HOST='%s', SOURCE_PORT=%s, SOURCE_USER='admin', SOURCE_PASSWORD='Admin-Pass-123!', SOURCE_SSL=1",
			host, portStr,
		)); err != nil {
			t.Fatalf("CHANGE REPLICATION SOURCE TO SOURCE_SSL=1: %v", err)
		}
		// START REPLICA must fail because the target server does not advertise CLIENT_SSL.
		_, err = adminDB.ExecContext(ctx, "START REPLICA")
		if err == nil || !strings.Contains(err.Error(), "CLIENT_SSL") {
			t.Fatalf("expected CLIENT_SSL refusal on START REPLICA against non-TLS primary, got %v", err)
		}
	})
}
