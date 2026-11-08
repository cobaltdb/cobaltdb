package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// PrestaShop 8's installer and storefront failed on:
//   - PRIMARY KEY `id_x` (`id_x`): MySQL accepts (and ignores) a name
//     before a primary key's columns, and an index type (USING BTREE);
//   - INSERT INTO t (a, b) (SELECT ...): a parenthesized source query,
//     also followed by UNION, as for INSERT ... SELECT ... UNION SELECT;
//   - SELECT ag.id_attribute_group ... FROM pa JOIN ag ... GROUP BY
//     id_attribute_group: MySQL finds an unqualified GROUP BY name among
//     the select items, so it is not ambiguous although both tables have
//     the column (the product page failed with "ambiguous column name");
//   - SELECT p.id_product FROM (...) p GROUP BY p.id_product named its
//     column "col0";
//   - in a grouped join, `ps.ref AS supplier_reference` returned another
//     table's supplier_reference column.
//
// Expected rows are MySQL 8.4's.
func TestPrestaShopStatementShapes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := engine.NewSession()
	sess.SetDoubleQuotedStrings(true) // as the MySQL protocol does
	ctx := engine.WithSession(context.Background(), sess)
	for _, s := range []string{
		"CREATE TABLE ps_session (id_session INT(11) UNSIGNED NOT NULL AUTO_INCREMENT, token VARCHAR(40), PRIMARY KEY `id_session` (`id_session`)) ENGINE=InnoDB",
		"CREATE TABLE ps_typed (id INT NOT NULL, PRIMARY KEY USING BTREE (id))",
		"INSERT INTO ps_session (token) VALUES ('a'), ('b')",
		"CREATE TABLE pa (id INT PRIMARY KEY, gid INT, pos INT)",
		"CREATE TABLE ag (gid INT PRIMARY KEY, name VARCHAR(10), pos INT)",
		"INSERT INTO pa VALUES (1, 10, 2), (2, 10, 1), (3, 20, 3)",
		"INSERT INTO ag VALUES (10, 'size', 1), (20, 'color', 2)",
		"CREATE TABLE acc (id_profile INT, role VARCHAR(10))",
		"INSERT INTO acc (id_profile, role) (SELECT id, \"465\" FROM pa WHERE id = 1)",
		"INSERT INTO acc (SELECT id + 10, 'x' FROM pa WHERE id = 2)",
		"INSERT INTO acc (id_profile, role) (SELECT 8, 'w') UNION (SELECT 9, 'v')",
		"INSERT INTO acc SELECT 20, 'u' UNION ALL SELECT 21, 't'",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT id_session, token FROM ps_session ORDER BY id_session":                                     "1 a|2 b",
		"SELECT id_profile, role FROM acc ORDER BY id_profile":                                             "1 465|8 w|9 v|12 x|20 u|21 t",
		"SELECT ag.gid, ag.name, COUNT(*) FROM pa JOIN ag ON ag.gid = pa.gid GROUP BY gid ORDER BY ag.pos": "10 size 2|20 color 1",
		"SELECT ag.gid AS g, COUNT(*) FROM pa JOIN ag ON ag.gid = pa.gid GROUP BY g ORDER BY g":            "10 2|20 1",
		"SELECT pa.gid, MAX(pa.pos) FROM pa LEFT JOIN ag ON ag.gid = pa.gid GROUP BY gid ORDER BY 1":       "10 2|20 3",
		"SELECT COLUMN_NAME FROM information_schema.KEY_COLUMN_USAGE WHERE TABLE_NAME = 'ps_typed'":        "id",
		"SELECT ag.gid, pa.id FROM pa JOIN ag ON ag.gid = pa.gid GROUP BY gid, id ORDER BY ag.gid, pa.id":  "10 1|10 2|20 3",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Errorf("%s: %v", q, err)
			continue
		}
		cols := rows.Columns()
		var got []string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				if b, ok := v.([]byte); ok {
					v = string(b)
				}
				parts = append(parts, fmt.Sprint(v))
			}
			got = append(got, strings.Join(parts, " "))
		}
		rows.Close()
		if strings.Join(got, "|") != want {
			t.Errorf("%s = %q, want %q", q, strings.Join(got, "|"), want)
		}
	}
	// A qualified column of a grouped query over a derived table is named
	// after the column (it was "col0"; the new-products page read rows by
	// name and failed).
	for q, want := range map[string]string{
		"SELECT p.id FROM (SELECT p.id, p.gid FROM pa p) p GROUP BY p.id":                     "id",
		"SELECT p.gid, COUNT(DISTINCT p.id) c FROM (SELECT id, gid FROM pa) p GROUP BY p.gid": "gid,c",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if got := strings.Join(rows.Columns(), ","); got != want {
			t.Errorf("%s: columns %s, want %s", q, got, want)
		}
		rows.Close()
	}
	// An aliased column of a grouped join whose alias names another
	// table's column reads its own column (the cart's supplier_reference
	// came from ps_product instead of ps_product_supplier).
	for _, st := range []string{
		"CREATE TABLE prod (id INT PRIMARY KEY, supplier_reference VARCHAR(10), sid INT)",
		"CREATE TABLE psup (pid INT, sid INT, ref VARCHAR(10))",
		"CREATE TABLE cartp (cart INT, pid INT)",
		"INSERT INTO prod VALUES (1, '', 1), (2, 'own', 1)",
		"INSERT INTO psup VALUES (1, 1, 'demo_1'), (2, 1, 'demo_2')",
		"INSERT INTO cartp VALUES (6, 1), (6, 2)",
	} {
		if _, err := db.Exec(ctx, st); err != nil {
			t.Fatalf("%s: %v", st, err)
		}
	}
	rows, err := db.Query(ctx, "SELECT cartp.pid, psup.ref supplier_reference, prod.supplier_reference AS ref FROM cartp "+
		"LEFT JOIN prod ON prod.id = cartp.pid LEFT JOIN psup ON psup.pid = cartp.pid AND psup.sid = prod.sid WHERE cartp.cart = 6 GROUP BY cartp.pid ORDER BY cartp.pid")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var id, a, b interface{}
		if err := rows.Scan(&id, &a, &b); err != nil {
			t.Fatal(err)
		}
		got = append(got, fmt.Sprint(id, " ", a, " ", b))
	}
	rows.Close()
	if strings.Join(got, "|") != "1 demo_1 |2 demo_2 own" {
		t.Errorf("aliased columns of a grouped join: %q", strings.Join(got, "|"))
	}
	// Two different select columns named like the GROUP BY name stay
	// ambiguous, as in MySQL.
	if _, err := db.Query(ctx, "SELECT pa.pos, ag.pos FROM pa JOIN ag ON ag.gid = pa.gid GROUP BY pos"); err == nil {
		t.Error("GROUP BY pos with pa.pos and ag.pos selected: want an ambiguous column error")
	}
}
