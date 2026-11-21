package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// MySQL reads "text" as a string literal unless sql_mode has ANSI_QUOTES;
// the engine read it as an identifier, so WHERE name = "bob" failed with
// "column not found: bob" over the MySQL protocol. MySQL connections now
// follow MySQL (SET sql_mode with ANSI_QUOTES or ANSI switches back), and
// the engine API keeps the SQL-standard reading.
func TestMySQLDoubleQuotedStrings(t *testing.T) {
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
	for _, s := range []string{
		"CREATE TABLE people (id INT PRIMARY KEY, name TEXT)",
		`INSERT INTO people VALUES (1, "bob"), (2, "it's ""quoted"""), (3, 'x')`,
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	str := func(q string, args ...interface{}) string {
		t.Helper()
		var v string
		if err := db.QueryRowContext(ctx, q, args...).Scan(&v); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		return v
	}
	if got := str(`SELECT id FROM people WHERE name = "bob"`); got != "1" {
		t.Errorf(`name = "bob": id %s`, got)
	}
	if got := str(`SELECT name FROM people WHERE id = 2`); got != `it's "quoted"` {
		t.Errorf("stored %q", got)
	}
	if got := str(`SELECT CONCAT("a", 'b', "c")`); got != "abc" {
		t.Errorf(`CONCAT("a", 'b', "c") = %q`, got)
	}
	if got := str(`SELECT COUNT(*) FROM people WHERE name <> ?`, "x"); got != "2" {
		t.Errorf("with a placeholder: %s", got)
	}

	if _, err := db.ExecContext(ctx, "SET sql_mode = 'STRICT_TRANS_TABLES,ANSI_QUOTES'"); err != nil {
		t.Fatal(err)
	}
	// MySQL shows the modes in its own order.
	if got := str(`SELECT @@sql_mode`); got != "ANSI_QUOTES,STRICT_TRANS_TABLES" {
		t.Errorf("@@sql_mode = %q", got)
	}
	if got := str(`SELECT "name" FROM people WHERE id = 3`); got != "x" {
		t.Errorf(`with ANSI_QUOTES "name" is the column: %q`, got)
	}
	if _, err := db.ExecContext(ctx, "SET sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if got := str(`SELECT "name" FROM people WHERE id = 3`); got != "name" {
		t.Errorf(`without ANSI_QUOTES "name" is a string: %q`, got)
	}

	// The engine API is unchanged: "name" is the column.
	var v string
	if err := edb.QueryRow(ctx, `SELECT "name" FROM people WHERE id = 3`).Scan(&v); err != nil || v != "x" {
		t.Errorf(`engine API "name" = %q, %v; want the column value x`, v, err)
	}
}
