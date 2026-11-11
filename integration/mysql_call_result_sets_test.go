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

// TestMySQLCallSendsEveryResultSet pins MySQL's CALL of a procedure that
// runs several SELECTs: the client gets each result set in order (more
// results flagged), then the CALL's OK packet, and the connection stays
// usable. Only the last SELECT's rows were sent.
func TestMySQLCallSendsEveryResultSet(t *testing.T) {
	edb, err := engine.Open(t.TempDir()+"/call.db", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE t1 (id INT, name VARCHAR(10))",
		"INSERT INTO t1 VALUES (1, 'a'), (2, 'b')",
		"CREATE PROCEDURE two() BEGIN SELECT id FROM t1 ORDER BY id; SELECT name, id * 10 FROM t1 WHERE id = 2; END",
		"CREATE PROCEDURE one() SELECT COUNT(*) FROM t1",
		"CREATE PROCEDURE twop(x INT) BEGIN SELECT id FROM t1 WHERE id >= x; SELECT COUNT(*) FROM t1; END",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	rows, err := db.QueryContext(ctx, "CALL two()")
	if err != nil {
		t.Fatal(err)
	}
	var sets []string
	for {
		cols, _ := rows.Columns()
		set := fmt.Sprint(len(cols)) + ":"
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			for _, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				set += fmt.Sprintf("%v,", v)
			}
		}
		sets = append(sets, set)
		if !rows.NextResultSet() {
			break
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = rows.Close()
	if got, want := fmt.Sprint(sets), "[1:1,2, 2:b,20,]"; got != want {
		t.Fatalf("result sets = %s, want %s", got, want)
	}
	// With an argument the driver prepares the CALL: binary result sets.
	prows, err := db.QueryContext(ctx, "CALL twop(?)", 2)
	if err != nil {
		t.Fatal(err)
	}
	var got []int64
	for {
		for prows.Next() {
			var v int64
			if err := prows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			got = append(got, v)
		}
		if !prows.NextResultSet() {
			break
		}
	}
	if err := prows.Err(); err != nil {
		t.Fatal(err)
	}
	_ = prows.Close()
	if fmt.Sprint(got) != "[2 2]" {
		t.Fatalf("prepared CALL result sets = %v, want [2 2]", got)
	}
	var n int
	if err := db.QueryRowContext(ctx, "CALL one()").Scan(&n); err != nil || n != 2 {
		t.Fatalf("CALL one() = %d, %v", n, err)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM t1").Scan(&n); err != nil || n != 2 {
		t.Fatalf("connection after CALL: %d, %v", n, err)
	}
}
