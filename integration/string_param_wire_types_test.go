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

// A string parameter of a prepared statement takes the type MySQL 8.4
// derives from its context: a DECIMAL(65,30) in arithmetic when its text
// is no non-negative BIGINT or the other operand is a DECIMAL literal,
// and in ROUND/TRUNCATE; the binary results carry thirty decimals as
// MySQL's do. They were DOUBLEs (3.5).
func TestStringParameterWireTypes(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, tc := range []struct {
		sql, arg, typ, want string
	}{
		{"SELECT ? + 1", "2.5", "DECIMAL", "3.500000000000000000000000000000"},
		{"SELECT ? + 1", "-3", "DECIMAL", "-2.000000000000000000000000000000"},
		{"SELECT ? + 1.5", "5", "DECIMAL", "6.500000000000000000000000000000"},
		{"SELECT ROUND(?, 1)", "7", "DECIMAL", "7.0"},
		{"SELECT ROUND(?, 1)", "2.25", "DECIMAL", "2.3"},
		{"SELECT ? + 1", "5", "BIGINT", "6"},
	} {
		stmt, err := db.PrepareContext(ctx, tc.sql)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := stmt.QueryContext(ctx, tc.arg)
		if err != nil {
			t.Fatal(tc.sql, err)
		}
		types, _ := rows.ColumnTypes()
		var got string
		if rows.Next() {
			if err := rows.Scan(&got); err != nil {
				t.Fatal(err)
			}
		}
		_ = rows.Close()
		_ = stmt.Close()
		if len(types) != 1 || types[0].DatabaseTypeName() != tc.typ || got != tc.want {
			typ := ""
			if len(types) == 1 {
				typ = types[0].DatabaseTypeName()
			}
			t.Errorf("%s with %q: %s %q, want %s %q", tc.sql, tc.arg, typ, got, tc.typ, tc.want)
		}
	}
}
