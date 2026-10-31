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

// TestMySQLMixedTypeResultColumns: the MySQL protocol declared each result
// column with the type of its FIRST non-NULL value, so later values of
// another type were mangled: through prepared statements (binary protocol)
// CASE ... THEN 1 ELSE 2.5 END returned 2 and a string returned 0; through
// the text protocol the driver failed to parse them as the declared integer.
func TestMySQLMixedTypeResultColumns(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("admin@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	for _, s := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r REAL)",
		"INSERT INTO t VALUES (1, 5, 1.5), (2, 9223372036854775807, 2.25)",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT CASE WHEN id = 1 THEN 1 ELSE 2.5 END FROM t ORDER BY id", "1;2.5"},
		{"SELECT CASE WHEN id = 1 THEN 1 ELSE 'x' END FROM t ORDER BY id", "1;x"},
		{"SELECT IIF(id = 1, i, r) FROM t ORDER BY id", "5;2.25"},
		{"SELECT i * 2.5e0 FROM t ORDER BY id", "12.5;2.305843009213694e+19"},
	} {
		for _, prepared := range []bool{false, true} {
			var rows *sql.Rows
			if prepared {
				st, err := db.PrepareContext(ctx, tc.sql)
				if err != nil {
					t.Fatalf("prepare %s: %v", tc.sql, err)
				}
				rows, err = st.QueryContext(ctx)
				st.Close()
				if err != nil {
					t.Fatalf("%s: %v", tc.sql, err)
				}
			} else if rows, err = db.QueryContext(ctx, tc.sql); err != nil {
				t.Fatalf("%s: %v", tc.sql, err)
			}
			got := ""
			for rows.Next() {
				var v sql.RawBytes
				if err := rows.Scan(&v); err != nil {
					t.Fatalf("%s (prepared=%v): scan: %v", tc.sql, prepared, err)
				}
				if got != "" {
					got += ";"
				}
				got += string(v)
			}
			rows.Close()
			if got != tc.want {
				t.Errorf("%s (prepared=%v) = %q, want %q", tc.sql, prepared, got, tc.want)
			}
		}
	}
}
