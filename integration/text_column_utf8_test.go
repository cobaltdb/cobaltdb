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

// Text columns hold UTF-8: other bytes are refused with MySQL's 1366
// "Incorrect string value: '\xFF\xFEdefg...' for column 'c' at row 1"
// (they were stored as given), binary columns keep them, and a DOUBLE
// parameter written to a BOOLEAN rounds half to even, as in MySQL 8.4.
func TestTextColumnsRefuseInvalidUTF8(t *testing.T) {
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
	if _, err := db.ExecContext(ctx, "CREATE TABLE us (id INT PRIMARY KEY, c VARCHAR(50), b VARBINARY(10), f BOOLEAN)"); err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "INSERT INTO us (id, c) VALUES (1, CONCAT('abc', 0xFFFE, 'defghijklmnop'))")
	if err == nil || !strings.Contains(err.Error(), `Error 1366 (HY000): Incorrect string value: '\xFF\xFEdefg...' for column 'c' at row 1`) {
		t.Fatalf("literal: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO us (id, c) VALUES (?, ?)", 2, []byte{0xff, 0x00}); err == nil || !strings.Contains(err.Error(), "1366") {
		t.Fatalf("parameter: %v", err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO us (id, c, b, f) VALUES (?, ?, ?, ?), (4, 'é', NULL, ?)", 3, "ok ç", []byte{0xff, 0xfe}, 2.5, -2.5); err != nil {
		t.Fatal(err)
	}
	var c, b, f string
	if err := db.QueryRowContext(ctx, "SELECT HEX(c), HEX(b), GROUP_CONCAT(f ORDER BY id) FROM us WHERE id IN (3, 4) GROUP BY id = 3 ORDER BY id = 3 DESC LIMIT 1").Scan(&c, &b, &f); err != nil {
		t.Fatal(err)
	}
	if c != "6F6B20C3A7" || b != "FFFE" || f != "2" {
		t.Fatalf("got %s %s %s", c, b, f)
	}
	var neg string
	if err := db.QueryRowContext(ctx, "SELECT f FROM us WHERE id = 4").Scan(&neg); err != nil || neg != "-2" {
		t.Fatalf("BOOLEAN of -2.5: %q %v", neg, err)
	}
}
