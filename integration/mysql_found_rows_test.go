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

// MySQL reports an UPDATE's changed rows (an UPDATE setting a value to
// itself changes none) unless the client sets CLIENT_FOUND_ROWS; the server
// always reported matched rows, and sent no "Rows matched: m  Changed: c"
// info (mysql2 reads changedRows from it). go-sql-driver asks for found
// rows only with clientFoundRows=true.
func TestMySQLFoundRowsCapability(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, tc := range []struct {
		dsn                   string
		same, mixed, rowCount int64
	}{
		{"", 0, 1, 0},                      // changed rows, as MySQL
		{"&clientFoundRows=true", 1, 2, 1}, // matched rows
	} {
		db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s%s", srv.Addr(), tc.dsn))
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		for _, q := range []string{"DROP TABLE IF EXISTS cr", "CREATE TABLE cr (id INT PRIMARY KEY, v INT)", "INSERT INTO cr VALUES (1, 1), (2, 2)"} {
			if _, err := db.ExecContext(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
		affected := func(q string) int64 {
			t.Helper()
			r, err := db.ExecContext(ctx, q)
			if err != nil {
				t.Fatal(err)
			}
			n, err := r.RowsAffected()
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		if n := affected("UPDATE cr SET v = 1 WHERE id = 1"); n != tc.same {
			t.Errorf("%q: UPDATE to the same value affected %d, want %d", tc.dsn, n, tc.same)
		}
		var rc int64
		if err := db.QueryRowContext(ctx, "SELECT ROW_COUNT()").Scan(&rc); err != nil || rc != tc.rowCount {
			t.Errorf("%q: ROW_COUNT() = %d, %v; want %d", tc.dsn, rc, err, tc.rowCount)
		}
		if n := affected("UPDATE cr SET v = 1"); n != tc.mixed {
			t.Errorf("%q: UPDATE of one changed, one unchanged row affected %d, want %d", tc.dsn, n, tc.mixed)
		}
		if n := affected("UPDATE cr SET v = 7 WHERE id IN (1, 2)"); n != 2 {
			t.Errorf("%q: UPDATE changing two rows affected %d, want 2", tc.dsn, n)
		}
		if n := affected("INSERT INTO cr VALUES (3, 3)"); n != 1 {
			t.Errorf("%q: INSERT affected %d, want 1", tc.dsn, n)
		}
		_ = db.Close()
	}
}
