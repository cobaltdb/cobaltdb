package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Index names are per table in MySQL. The catalog keeps them catalog-wide,
// and a name another table used was shown table-prefixed (KEY
// `sr_a`), unnamed keys were `<table>_<cols>_idx` / `<table>_uniq_<n>`
// (a mysqldump of PrestaShop failed to load into MySQL: "Identifier name
// ... is too long"), CREATE INDEX a ON t2 failed when t1 had an index a,
// and ALTER TABLE ADD INDEX (a) beside a key a failed with "Duplicate key
// name 'sr_a'". Keys now carry their in-table name (IndexDef.KeyName), and
// unnamed keys are named after their first column, then col_2, col_3.
// information_schema sorted names byte-wise (PRIMARY first) unless some
// table had a case-insensitive column; MySQL's columns are case-insensitive.
// Expected values are MySQL 8.4's.
func TestIndexNamesArePerTable(t *testing.T) {
	path := t.TempDir() + "/keys.db"
	db, err := engine.Open(path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	exec := func(s string) error {
		_, err := db.Exec(ctx, s)
		return err
	}
	rows := func(q string) string {
		t.Helper()
		r, err := db.Query(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer r.Close()
		cols := r.Columns()
		var out []string
		for r.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := r.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var parts []string
			for _, v := range vals {
				parts = append(parts, fmt.Sprint(v))
			}
			out = append(out, strings.Join(parts, " "))
		}
		return strings.Join(out, "|")
	}
	for _, s := range []string{
		"CREATE TABLE sq (id INT PRIMARY KEY, a INT, KEY a (a))",
		"CREATE TABLE sr (id INT PRIMARY KEY, a INT, KEY a (a))",
		"ALTER TABLE sr ADD INDEX (a), ADD UNIQUE (id, a)",
		"CREATE TABLE sp (id INT PRIMARY KEY, id_product INT, id_shop INT, `from` DATETIME, " +
			"KEY (id_product, id_shop, `from`), KEY (id_shop), UNIQUE KEY id_product_2 (id_product, id_shop), UNIQUE (id_shop, id_product))",
	} {
		if err := exec(s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	got := rows("SHOW CREATE TABLE sr")
	if !strings.Contains(got, "UNIQUE KEY `id` (`id`,`a`),\n  KEY `a` (`a`),\n  KEY `a_2` (`a`)\n)") {
		t.Errorf("SHOW CREATE TABLE sr:\n%s", got)
	}
	got = rows("SHOW CREATE TABLE sp")
	if !strings.Contains(got, "PRIMARY KEY (`id`),\n  UNIQUE KEY `id_product_2` (`id_product`,`id_shop`),\n  UNIQUE KEY `id_shop_2` (`id_shop`,`id_product`),\n"+
		"  KEY `id_product` (`id_product`,`id_shop`,`from`),\n  KEY `id_shop` (`id_shop`)\n)") {
		t.Errorf("SHOW CREATE TABLE sp:\n%s", got)
	}
	if err := exec("CREATE INDEX a ON sq (id)"); err == nil || !strings.Contains(err.Error(), "Duplicate key name 'a'") {
		t.Errorf("CREATE INDEX a on a table with a key a: %v, want Duplicate key name 'a'", err)
	}
	if err := exec("DROP INDEX a ON sr"); err != nil {
		t.Fatal(err)
	}
	if got := rows("SELECT TABLE_NAME, INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME IN ('sq', 'sr') AND SEQ_IN_INDEX = 1 ORDER BY TABLE_NAME, INDEX_NAME"); got != "sq a|sq PRIMARY|sr a_2|sr id|sr PRIMARY" {
		t.Errorf("STATISTICS after DROP INDEX a ON sr: %s", got)
	}
	if err := exec("ALTER TABLE sr RENAME INDEX a_2 TO a"); err != nil {
		t.Fatal(err)
	}
	if got := rows("SHOW INDEX FROM sr WHERE Key_name = 'a'"); !strings.HasPrefix(got, "sr 1 a 1 a") {
		t.Errorf("SHOW INDEX after RENAME INDEX a_2 TO a: %s", got)
	}
	if err := exec("INSERT INTO sr VALUES (1, 1)"); err != nil {
		t.Fatal(err)
	}
	if err := exec("INSERT INTO sp VALUES (1, 1, 1, NULL), (2, 1, 1, NULL)"); err == nil || !strings.Contains(err.Error(), "id_product_2") {
		t.Errorf("duplicate in sp: %v, want the key name id_product_2", err)
	}
	if err := exec("CREATE TABLE sl LIKE sr"); err != nil {
		t.Fatal(err)
	}
	if got := rows("SELECT INDEX_NAME FROM information_schema.STATISTICS WHERE TABLE_NAME = 'sl' AND SEQ_IN_INDEX = 1 ORDER BY INDEX_NAME"); got != "a|id|PRIMARY" {
		t.Errorf("CREATE TABLE LIKE keys: %s", got)
	}
	// In-table names survive a reopen.
	before := rows("SHOW CREATE TABLE sp")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if db, err = engine.Open(path, nil); err != nil {
		t.Fatal(err)
	}
	if got := rows("SHOW CREATE TABLE sp"); got != before {
		t.Errorf("SHOW CREATE TABLE sp after reopen:\n%s\nwant\n%s", got, before)
	}
	if err := exec("DROP INDEX id_shop ON sp"); err != nil {
		t.Errorf("DROP INDEX id_shop ON sp after reopen: %v", err)
	}
}
