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

// DECIMAL values with 16+ significant digits at their scale. Firefly III
// keeps balances in DECIMAL(32,12) and read 4288.100000000000 back as
// 4288.100000000001: results were formatted by rounding f * 10^scale,
// which carries f's binary error times 10^12. Results whose digits a
// float64 cannot carry (100000.1 - 0.000000000001) and DECIMAL sums of
// them now stay exact. Expected strings are MySQL 8.4's.
func TestDecimalWideScaleDigits(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, q := range []string{
		"CREATE TABLE dz (id INT PRIMARY KEY, a DECIMAL(32,12), b DECIMAL(32,12), c DECIMAL(10,2))",
		"INSERT INTO dz VALUES (1, '4288.100000000000', 4288.100000000000, 2.675), (2, '4299.19', -11.09, 1.005), (3, 100000.1, '99999999999999.999999999999', 12345678.99)",
		"UPDATE dz SET b = '4288.100000000000' WHERE id = 2",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows := func(q string) string {
		t.Helper()
		rs, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rs.Close()
		cols, _ := rs.Columns()
		var out []string
		for rs.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rs.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, v.String)
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "; ")
	}
	for q, want := range map[string]string{
		"SELECT a, b, c FROM dz ORDER BY id": "4288.100000000000 4288.100000000000 2.68; " +
			"4299.190000000000 4288.100000000000 1.01; 100000.100000000000 99999999999999.999999999999 12345678.99",
		"SELECT CONCAT(a), CAST(4288.1e0 AS DECIMAL(16,12)) FROM dz WHERE id = 1": "4288.100000000000 4288.100000000000",
		"SELECT a - 0.000000000001, a + b FROM dz ORDER BY id": "4288.099999999999 8576.200000000000; " +
			"4299.189999999999 8587.290000000000; 100000.099999999999 100000000100000.099999999999",
		"SELECT SUM(a - 0.000000000001), AVG(a - 0.000000000001), SUM(a) FROM dz": "108587.389999999997 36195.7966666666656667 108587.390000000000",
		"SELECT SUM(a - 0.000000000001) OVER (ORDER BY id) FROM dz":               "4288.099999999999; 8587.289999999998; 108587.389999999997",
	} {
		if got := rows(q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}
