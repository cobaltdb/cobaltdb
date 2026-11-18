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

// TestSQLPrepareResolvesTables pins two MySQL details of SQL-level
// prepared statements: PREPARE of a statement naming a missing table
// fails with 1146 (it was kept and failed only at EXECUTE), while a
// session temporary table counts; and EXECUTE with the wrong number of
// USING variables is 1210 "Incorrect arguments to EXECUTE" (it was 1105).
func TestSQLPrepareResolvesTables(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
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
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY)",
		"CREATE TEMPORARY TABLE tmp (id INT)",
		"PREPARE ok1 FROM 'SELECT id FROM t WHERE id > ?'",
		"PREPARE ok2 FROM 'INSERT INTO tmp VALUES (?)'",
		"PREPARE ok3 FROM 'WITH c AS (SELECT 1 AS x) SELECT x FROM c'",
	} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"PREPARE bad FROM 'SELECT * FROM nosuch'":        "Error 1146",
		"PREPARE bad FROM 'UPDATE nosuch SET a = 1'":     "Error 1146",
		"PREPARE bad FROM 'SELECT 1 FROM t JOIN nosuch'": "Error 1146",
		"EXECUTE ok1": "Error 1210 (HY000): Incorrect arguments to EXECUTE",
	} {
		_, err := conn.ExecContext(ctx, q)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %s", q, err, want)
		}
	}
}
