package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/auth"
	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// TestMySQLInformationSchema: information_schema queries (what ORMs and
// migration tools run to inspect a schema) were parse errors, schema-
// qualified names (db.table) were rejected, and SHOW VARIABLES, SHOW STATUS
// and SHOW WARNINGS returned the table list.
func TestMySQLInformationSchema(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	a := auth.NewAuthenticator()
	defer a.Stop()
	a.Enable()
	for _, u := range []struct {
		name  string
		admin bool
	}{{"admin", true}, {"reader", false}} {
		if err := a.CreateUser(u.name, "Str0ng-Pass-word!", u.admin); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.GrantPermission("reader", "", "orders", []string{"SELECT"}); err != nil {
		t.Fatal(err)
	}
	srv := protocol.NewMySQLServer(edb, "8.0.0-CobaltDB-Test")
	srv.SetAuthenticator(a)
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	open := func(user string) (*sql.Conn, func()) {
		db, err := sql.Open("mysql", fmt.Sprintf("%s:Str0ng-Pass-word!@tcp(%s)/shop?timeout=3s", user, srv.Addr()))
		if err != nil {
			t.Fatal(err)
		}
		conn, err := db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return conn, func() { _ = conn.Close(); _ = db.Close() }
	}
	conn, closeConn := open("admin")
	defer closeConn()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE customers (id INT PRIMARY KEY, email VARCHAR(100) NOT NULL UNIQUE)",
		"CREATE TABLE orders (id INT PRIMARY KEY AUTO_INCREMENT, customer_id INT, total INT DEFAULT 0, " +
			"KEY orders_total (total), CONSTRAINT orders_customer FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE)",
		"CREATE VIEW big_orders AS SELECT id, total FROM orders WHERE total > 100",
	} {
		if _, err := conn.ExecContext(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	query := func(c *sql.Conn, q string) string {
		t.Helper()
		rows, err := c.QueryContext(ctx, q)
		if err != nil {
			return "ERR: " + err.Error()
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return "SCANERR: " + err.Error()
			}
			var cells []string
			for _, v := range vals {
				if v.Valid {
					cells = append(cells, v.String)
				} else {
					cells = append(cells, "NULL")
				}
			}
			out = append(out, strings.Join(cells, "|"))
		}
		if err := rows.Err(); err != nil {
			return "ROWSERR: " + err.Error()
		}
		return strings.Join(out, ";")
	}
	for _, tc := range []struct{ sql, want string }{
		{"SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY table_name",
			"big_orders|VIEW;customers|BASE TABLE;orders|BASE TABLE"},
		{"SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = 'shop' AND TABLE_TYPE = 'BASE TABLE' ORDER BY 1",
			"customers;orders"},
		{"SELECT column_name, is_nullable, data_type, column_key, extra, column_default FROM information_schema.columns " +
			"WHERE table_schema = DATABASE() AND table_name = 'orders' ORDER BY ordinal_position",
			"id|NO|int|PRI|auto_increment|NULL;customer_id|YES|int|MUL||NULL;total|YES|int|MUL||0"}, // MUL: the foreign key's index, as in MySQL 8.4
		{"SELECT index_name, column_name, non_unique FROM information_schema.statistics WHERE table_name = 'customers' ORDER BY index_name",
			"PRIMARY|id|0;email|email|0"},
		{"SELECT kcu.column_name, kcu.referenced_table_name, kcu.referenced_column_name, rc.delete_rule " +
			"FROM information_schema.key_column_usage kcu JOIN information_schema.referential_constraints rc " +
			"ON rc.constraint_name = kcu.constraint_name WHERE kcu.table_name = 'orders'",
			"customer_id|customers|id|CASCADE"},
		{"SELECT COUNT(*) FROM shop.orders", "0"},
		{"SHOW TABLES", "big_orders;customers;orders"},
		{"SHOW FULL TABLES WHERE Table_type = 'VIEW'", "big_orders|VIEW"},
		{"SHOW VARIABLES LIKE 'version'", "version|8.0.0-CobaltDB-Test"},
		{"SHOW WARNINGS", ""},
		{"SHOW COLUMNS FROM orders LIKE 'cust%'", "customer_id|int|YES|MUL|NULL|"},
	} {
		if got := query(conn, tc.sql); got != tc.want {
			t.Errorf("%s\n got %q\nwant %q", tc.sql, got, tc.want)
		}
	}
	rows, err := conn.QueryContext(ctx, "SHOW TABLES")
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := rows.Columns()
	_ = rows.Close()
	if strings.Join(cols, ",") != "Tables_in_shop" {
		t.Errorf("SHOW TABLES column = %v, want Tables_in_shop", cols)
	}

	// A user with a table-scoped grant reads information_schema like a
	// table-less SELECT, but still not other tables. information_schema and
	// SHOW list only the tables the user holds a privilege on (they listed
	// every table's columns, keys and view definitions; SHOW TABLES needed
	// a global grant).
	rconn, closeReader := open("reader")
	defer closeReader()
	for _, tc := range []struct{ sql, want string }{
		{"SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE() ORDER BY 1", "orders"},
		{"SELECT COUNT(*) FROM information_schema.columns WHERE table_name <> 'orders'", "0"},
		{"SELECT COUNT(*) FROM information_schema.statistics WHERE table_name <> 'orders'", "0"},
		{"SELECT COUNT(*) FROM information_schema.views", "0"},
		{"SELECT constraint_name FROM information_schema.table_constraints ORDER BY 1", "PRIMARY;orders_customer"},
		{"SHOW TABLES", "orders"},
		{"SHOW TABLE STATUS LIKE 'cust%'", ""},
	} {
		if got := query(rconn, tc.sql); got != tc.want {
			t.Errorf("reader: %s\n got %q\nwant %q", tc.sql, got, tc.want)
		}
	}
	if err := a.GrantPermission("reader", "", "customers", []string{"INSERT"}); err != nil {
		t.Fatal(err)
	}
	if got := query(rconn, "SHOW TABLES"); got != "customers;orders" {
		t.Errorf("reader SHOW TABLES after GRANT INSERT ON customers: %q", got)
	}
	if got := query(rconn, "SELECT * FROM customers"); !strings.HasPrefix(got, "ERR:") {
		t.Errorf("reader read customers: %q", got)
	}

	// WITH ... DELETE is a write: routed to Exec and authorized as DELETE.
	if _, err := conn.ExecContext(ctx, "INSERT INTO customers VALUES (1, 'a@x'), (2, 'b@x')"); err != nil {
		t.Fatal(err)
	}
	if _, err := rconn.ExecContext(ctx, "WITH gone AS (SELECT 1 AS id) DELETE FROM orders WHERE id IN (SELECT id FROM gone)"); err == nil {
		t.Error("a SELECT-only user ran WITH ... DELETE")
	}
	res, err := conn.ExecContext(ctx, "WITH gone AS (SELECT id FROM customers WHERE email = 'b@x') DELETE FROM customers WHERE id IN (SELECT id FROM gone)")
	if err != nil {
		t.Fatalf("WITH ... DELETE: %v", err)
	}
	if n, _ := res.RowsAffected(); n != 1 {
		t.Errorf("WITH ... DELETE affected %d rows, want 1", n)
	}
}
