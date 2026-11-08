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

// MySQL's DECIMAL arithmetic is exact and its results carry a scale; the
// server sent 0.1 + 0.2 as 0.30000000000000004 and SUM over a
// DECIMAL(10,2) column as 30.5 (MySQL: 30.50). Expressions with DECIMAL
// operands, integer division and AVG/SUM are now sent as DECIMAL with
// MySQL's scale. Expected strings are MySQL 8.4's.
func TestMySQLDecimalResultScale(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, q := range []string{
		"CREATE TABLE dm (id INT PRIMARY KEY, a DECIMAL(10,2), b DECIMAL(8,3), n INT)",
		"INSERT INTO dm VALUES (1, 0.10, 1.005, 3), (2, 0.20, 2.500, 4), (3, 10.50, NULL, 5)",
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	row := func(q string) string {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			cells := make([]string, len(vals))
			for i, v := range vals {
				cells[i] = "NULL"
				if v.Valid {
					cells[i] = v.String
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(out, ";")
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT 0.1 + 0.2, 1.50 * 2, 10.5 / 3, -0.25, 1.0 - 0.9", "0.3|3.00|3.50000|-0.25|0.1"},
		{"SELECT a + b, a * b, a * n, a / n, a - 0.05 FROM dm ORDER BY id",
			"1.105|0.10050|0.30|0.033333|0.05;2.700|0.50000|0.80|0.050000|0.15;NULL|NULL|52.50|2.100000|10.45"},
		{"SELECT SUM(a), AVG(a), MIN(b), MAX(a), SUM(b), SUM(a * n) FROM dm", "10.80|3.600000|1.005|10.50|3.505|53.60"},
		// A CASE/IF inside an aggregate has its widest branch's scale
		// (SUM(CASE ... THEN a ELSE 0 END) printed 10.6).
		{"SELECT SUM(CASE WHEN n > 3 THEN a ELSE 0 END), SUM(IF(n = 3, a, 0)), MAX(CASE WHEN n = 3 THEN a END), SUM(IF(n = 3, 1.5, 2)), SUM(CASE WHEN n > 3 THEN n ELSE 0 END) FROM dm",
			"10.70|0.10|0.10|5.5|9"},
		{"SELECT n / 2, SUM(n), AVG(n) FROM dm WHERE id = 1", "1.5000|3|3.0000"},
		// A row-level IF/CASE whose branches are DECIMALs of one scale
		// prints that scale (PrestaShop's cart printed 5.49 for 5.490000).
		{"SELECT IF(n > 3, a, 0.00), CASE WHEN n = 3 THEN a ELSE a + 1 END FROM dm ORDER BY id", "0.00|0.10;0.20|1.20;10.50|11.50"},
		{"SELECT id, SUM(a) OVER (ORDER BY id) FROM dm ORDER BY id", "1|0.10;2|0.30;3|10.80"},
		{"SELECT (SELECT MAX(a) FROM dm) m", "10.50"},
		// Through derived tables and CTEs (they lost the scale: 10.8).
		{"SELECT s, x.n FROM (SELECT SUM(a) s, MAX(n) n FROM dm) x", "10.80|5"},
		{"SELECT d.a, d.t FROM (SELECT a, a * 2 t FROM dm WHERE id = 1) d", "0.10|0.20"},
		{"WITH t AS (SELECT n, SUM(a) s FROM dm GROUP BY n) SELECT s FROM t ORDER BY n", "0.10;0.20;10.50"},
		{"WITH t (k, s) AS (SELECT n, a FROM dm), u AS (SELECT s FROM t WHERE k = 5) SELECT u.s FROM u", "10.50"},
		{"SELECT x.s + 1 FROM (SELECT SUM(a) s FROM dm) x", "11.80"},
	} {
		if got := row(tc.sql); got != tc.want {
			t.Errorf("%s\n got  %q\n want %q", tc.sql, got, tc.want)
		}
	}
}
