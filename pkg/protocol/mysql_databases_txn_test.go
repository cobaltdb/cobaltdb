package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"
)

// mysqldump --single-transaction starts its snapshot transaction and then
// selects the database to dump; in multi-database mode USE refused to
// leave the default database while a transaction was open, so every such
// dump failed ("cannot change the database while a transaction is open").
// A transaction that has done nothing moves with the connection; one with
// changes still cannot leave its database.
func TestUseMovesUntouchedTransaction(t *testing.T) {
	srv, def, dbs := startMultiDatabaseServer(t, t.TempDir())
	defer func() { srv.Close(); dbs.Close(); def.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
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
		"CREATE DATABASE shop", "USE shop", "CREATE TABLE items (id INT PRIMARY KEY)", "INSERT INTO items VALUES (1), (2)",
		"CREATE DATABASE other", "USE other", "CREATE TABLE t (id INT)",
		"USE shop",
		"START TRANSACTION WITH CONSISTENT SNAPSHOT",
		"USE other",
	} {
		if err := exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// The snapshot transaction moved: it is open in other and reads it.
	if err := exec("INSERT INTO t VALUES (7)"); err != nil {
		t.Fatal(err)
	}
	if err := exec("USE shop"); err == nil || !strings.Contains(err.Error(), "transaction") {
		t.Fatalf("USE with changes open: %v", err)
	}
	if err := exec("ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM t").Scan(&n); err != nil || n != 0 {
		t.Fatalf("rolled-back insert visible: %d %v", n, err)
	}
	if err := exec("USE shop"); err != nil {
		t.Fatal(err)
	}
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM items").Scan(&n); err != nil || n != 2 {
		t.Fatalf("items: %d %v", n, err)
	}
}
