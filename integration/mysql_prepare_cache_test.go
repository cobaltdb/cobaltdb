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

// TestMySQLPrepareCacheFollowsSchema pins the MySQL server's prepare cache
// (a connection keeps the result columns COM_STMT_PREPARE worked out for a
// statement text): after DDL changes what the text returns, a new prepare
// reports the new columns, as before the cache.
func TestMySQLPrepareCacheFollowsSchema(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.4.0-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s&interpolateParams=false", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	exec := func(s string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	columns := func() []string {
		t.Helper()
		rows, err := db.QueryContext(ctx, "SELECT * FROM t WHERE id = ?", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		for rows.Next() {
		}
		return cols
	}
	exec("CREATE TABLE t (id INT PRIMARY KEY, a INT)")
	exec("INSERT INTO t VALUES (1, 2)")
	for i := 0; i < 3; i++ {
		if got := fmt.Sprint(columns()); got != "[id a]" {
			t.Fatalf("columns = %s, want [id a]", got)
		}
	}
	exec("ALTER TABLE t ADD COLUMN b VARCHAR(10)")
	if got := fmt.Sprint(columns()); got != "[id a b]" {
		t.Fatalf("after ADD COLUMN: columns = %s, want [id a b]", got)
	}
	exec("DROP TABLE t")
	exec("CREATE TABLE t (id INT PRIMARY KEY, z INT)")
	exec("INSERT INTO t VALUES (1, 3)")
	if got := fmt.Sprint(columns()); got != "[id z]" {
		t.Fatalf("after re-creation: columns = %s, want [id z]", got)
	}
	exec("BEGIN")
	exec("CREATE TEMPORARY TABLE t (id INT, tmp INT)")
	exec("INSERT INTO t VALUES (1, 4)")
	if got := fmt.Sprint(columns()); got != "[id tmp]" {
		t.Fatalf("temporary table: columns = %s, want [id tmp]", got)
	}
	exec("DROP TEMPORARY TABLE t")
	exec("COMMIT")
	if got := fmt.Sprint(columns()); got != "[id z]" {
		t.Fatalf("after dropping the temporary table: columns = %s, want [id z]", got)
	}
}
