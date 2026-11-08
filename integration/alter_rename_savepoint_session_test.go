package integration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	"github.com/go-sql-driver/mysql"
)

// Liquibase (Keycloak's migrations) writes ALTER TABLE db.a RENAME db.b,
// which failed to parse with the second qualifier. JDBC sets a savepoint
// right after setAutoCommit(false); a session with autocommit off is
// always in a transaction in MySQL, so SAVEPOINT begins one, and with
// autocommit on and no transaction it does nothing; CobaltDB failed both
// with "SAVEPOINT can only be used within a transaction". ROLLBACK TO an
// unknown savepoint is MySQL's 1305.
func TestAlterRenameQualifiedAndSessionSavepoints(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/app?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exec := func(q string) error {
		_, err := conn.ExecContext(ctx, q)
		return err
	}
	for _, q := range []string{
		"CREATE TABLE a1 (id INT PRIMARY KEY)",
		"ALTER TABLE app.a1 RENAME app.a2",
		"ALTER TABLE a2 RENAME AS app.a3",
		"SAVEPOINT s0", // autocommit on, no transaction: accepted, does nothing
		"SET autocommit = 0",
		"SAVEPOINT s1",
		"INSERT INTO a3 VALUES (1)",
		"SAVEPOINT s2",
		"INSERT INTO a3 VALUES (2)",
		"ROLLBACK TO SAVEPOINT s2",
		"COMMIT",
		"SET autocommit = 1",
	} {
		if err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var n int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM a3").Scan(&n); err != nil || n != 1 {
		t.Errorf("rows in a3 = %d, %v; want 1", n, err)
	}
	err = exec("ROLLBACK TO SAVEPOINT nope")
	var me *mysql.MySQLError
	if !errors.As(err, &me) || me.Number != 1305 || me.Message != "SAVEPOINT nope does not exist" {
		t.Errorf("ROLLBACK TO unknown savepoint: %v, want 1305 SAVEPOINT nope does not exist", err)
	}
}
