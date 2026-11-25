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

// ZEROFILL implies UNSIGNED, shows the display width in the column type
// (INT ZEROFILL is int(10) unsigned zerofill) and pads text results with
// zeros, as in MySQL 8.4; it was dropped, leaving a signed column.
func TestZerofillColumns(t *testing.T) {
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
	for _, q := range []string{
		"CREATE TABLE zf (id INT PRIMARY KEY, a INT ZEROFILL, b INT(5) ZEROFILL, d DECIMAL(6,2) ZEROFILL, f BIGINT ZEROFILL)",
		"INSERT INTO zf VALUES (1, 42, 7, 1.5, 9), (2, NULL, 123456, 9999.99, 0)",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	var got []string
	rows, err := db.QueryContext(ctx, "SELECT a, b, d, f, a + 0 FROM zf ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var a, b, d, f, plus sql.NullString
		if err := rows.Scan(&a, &b, &d, &f, &plus); err != nil {
			t.Fatal(err)
		}
		got = append(got, strings.Join([]string{a.String, b.String, d.String, f.String, plus.String}, "|"))
	}
	rows.Close()
	// go-sql-driver parses integer text into int64 (dropping the zeros, as
	// it does with MySQL); the DECIMAL text reaches it as sent. Integer
	// padding is checked in pkg/protocol (TestFormatZerofill).
	if want := "42|7|0001.50|9|42;|123456|9999.99|0|"; strings.Join(got, ";") != want {
		t.Fatalf("got %q, want %q", strings.Join(got, ";"), want)
	}
	var name, create string
	if err := db.QueryRowContext(ctx, "SHOW CREATE TABLE zf").Scan(&name, &create); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"`a` int(10) unsigned zerofill", "`b` int(5) unsigned zerofill", "`d` decimal(6,2) unsigned zerofill", "`f` bigint(20) unsigned zerofill"} {
		if !strings.Contains(create, want) {
			t.Fatalf("SHOW CREATE TABLE lacks %q:\n%s", want, create)
		}
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO zf (id, a) VALUES (3, -1)"); err == nil || !strings.Contains(err.Error(), "1264") {
		t.Fatalf("negative value into ZEROFILL: %v", err)
	}
}
