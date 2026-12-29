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

// Found with TypeORM 0.3 (synchronize twice, relations, query builder,
// transactions) against the server:
//   - its foreign-key introspection joins two derived tables that are
//     UNIONs of information_schema queries; the columns of a joined UNION
//     derived table were not resolved, so its d.col items vanished from
//     the result and the next column took their values (ON_UPDATE read
//     the referenced column), and synchronize recreated every foreign key;
//   - a derived table named like an existing table resolved its columns
//     from the table while reading rows from the derived table;
//   - an unknown qualified column in a join was dropped silently instead
//     of failing;
//   - INT columns were sent as LONGLONG, which mysql2 with
//     bigNumberStrings (TypeORM's default) returns as strings ("20").
func TestTypeORMCompat(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE k (a TEXT, x TEXT, y TEXT)",
		"CREATE TABLE r (a TEXT, d TEXT, e TEXT)",
		"INSERT INTO k VALUES ('a1', 'x1', 'y1')",
		"INSERT INTO r VALUES ('a1', 'd1', 'e1')",
	} {
		mustExec(t, db, ctx, s)
	}
	for q, want := range map[string]string{
		"SELECT k.x, r.d dd, r.e FROM (SELECT * FROM k) k JOIN (SELECT * FROM r UNION SELECT * FROM r) r ON r.a = k.a":                                                       "x1|d1|e1",
		"SELECT k.TABLE_NAME, r.d, r.e FROM (SELECT * FROM information_schema.tables WHERE TABLE_NAME = 'r') k JOIN (SELECT * FROM r UNION SELECT * FROM r) r ON r.a = 'a1'": "r|d1|e1",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	if _, err := db.Query(ctx, "SELECT k.nope, r.d FROM (SELECT * FROM k) k JOIN (SELECT * FROM r UNION SELECT * FROM r) r ON r.a = k.a"); err == nil {
		t.Error("unknown column k.nope accepted")
	}

	// INT is sent as INT (LONG), BIGINT as BIGINT, an INT value beyond 32
	// bits as BIGINT.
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
	conn, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/app?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	qctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE n (id INT PRIMARY KEY, s SMALLINT, b BIGINT, big BIGINT, flag BOOLEAN)",
		"INSERT INTO n VALUES (1, 2, 3, 4, true), (2, 2, 3, 5000000000, false)",
	} {
		if _, err := conn.ExecContext(qctx, s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := conn.QueryContext(qctx, "SELECT id, s, b, big, flag FROM n")
	if err != nil {
		t.Fatal(err)
	}
	types, _ := rows.ColumnTypes()
	var got []string
	for _, ct := range types {
		got = append(got, ct.DatabaseTypeName())
	}
	rows.Close()
	if fmt.Sprint(got) != "[INT SMALLINT BIGINT BIGINT TINYINT]" {
		t.Errorf("column types %v", got)
	}
}
