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
//     the column (the product page failed with "ambiguous column name").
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
	// Two different select columns named like the GROUP BY name stay
	// ambiguous, as in MySQL.
	if _, err := db.Query(ctx, "SELECT pa.pos, ag.pos FROM pa JOIN ag ON ag.gid = pa.gid GROUP BY pos"); err == nil {
		t.Error("GROUP BY pos with pa.pos and ag.pos selected: want an ambiguous column error")
	}
}
