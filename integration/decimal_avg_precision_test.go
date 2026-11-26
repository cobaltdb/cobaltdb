package integration

import (
	"database/sql"
	"fmt"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// AVG of DECIMAL values whose quotient needs more digits than a double
// holds is computed exactly at MySQL's scale (the sum's decimals + 4):
// AVG of DECIMAL(15,2) values near 10^13 is 2808641972530.882500, which
// the float quotient printed as ...882300.
func TestDecimalAvgPrecision(t *testing.T) {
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
	db.SetMaxOpenConns(1)
	for _, q := range []string{
		"CREATE TABLE dm (id INT PRIMARY KEY, g INT, a DECIMAL(15,2), b DECIMAL(17,4))",
		"INSERT INTO dm VALUES (1, 1, 9999999999999.99, 9999999999999.9999), (2, 1, 1234567890123.45, 1234567890123.4567), " +
			"(3, 2, -0.01, -0.0001), (4, 2, 0.10, 0.2000)",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT AVG(a) FROM dm", "2808641972530.882500"},
		{"SELECT AVG(b) FROM dm", "2808641972530.91412500"},
		{"SELECT AVG(a) FROM dm WHERE g = 1", "5617283945061.720000"},
		{"SELECT w FROM (SELECT id, AVG(a) OVER (ORDER BY id) AS w FROM dm) x WHERE id = 4", "2808641972530.882500"},
	} {
		var got string
		if err := db.QueryRow(c.sql).Scan(&got); err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		if got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
