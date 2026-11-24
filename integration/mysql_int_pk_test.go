package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// Over the MySQL protocol an INT PRIMARY KEY without AUTO_INCREMENT
// takes no generated value, as in MySQL 8.4: left out it is 1364, NULL
// is 1048, and in a non-strict session a left-out key is 0. The embedded
// API keeps SQLite's INTEGER PRIMARY KEY row id.
func TestMySQLIntegerPrimaryKeyWithoutAutoIncrement(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, "CREATE TABLE pk1 (id INT PRIMARY KEY, a INT)"); err != nil {
		t.Fatal(err)
	}
	for q, want := range map[string]string{
		"INSERT INTO pk1 (a) VALUES (1)":   "Field 'id' doesn't have a default value",
		"INSERT INTO pk1 VALUES (NULL, 2)": "Column 'id' cannot be null",
		"INSERT INTO pk1 () VALUES ()":     "Field 'id' doesn't have a default value",
	} {
		if _, err := db.ExecContext(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	if _, err := db.ExecContext(ctx, "SET sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO pk1 (a) VALUES (3)"); err != nil {
		t.Fatal(err)
	}
	var id, a int
	if err := db.QueryRowContext(ctx, "SELECT id, a FROM pk1").Scan(&id, &a); err != nil || id != 0 || a != 3 {
		t.Errorf("non-strict row = %d, %d (%v), want 0, 3", id, a, err)
	}
	// The embedded API keeps the row id.
	if _, err := edb.Exec(context.Background(), "CREATE TABLE pk2 (id INTEGER PRIMARY KEY, a INT)"); err != nil {
		t.Fatal(err)
	}
	if _, err := edb.Exec(context.Background(), "INSERT INTO pk2 (a) VALUES (1)"); err != nil {
		t.Errorf("embedded INSERT without a key: %v", err)
	}
}
