package protocol

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Result columns that read a table column carry MySQL's metadata: the
// database, the table's alias and name, the column's name and its key
// flags. Without them phpMyAdmin answered every query with "Current
// selection does not contain a unique column" and disabled editing.
// Expected flags are MySQL 8.4's for the same table and queries.
func TestResultColumnOrigins(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	for _, s := range []string{
		"CREATE TABLE country (rowid INT NOT NULL, code VARCHAR(2) NOT NULL, code_iso VARCHAR(3) DEFAULT NULL, label VARCHAR(128) NOT NULL, active TINYINT NOT NULL DEFAULT 1, PRIMARY KEY (rowid), UNIQUE KEY uk_code (code), UNIQUE KEY uk_label (label), KEY k_iso (code_iso, active))",
		"CREATE TABLE company (rowid INT NOT NULL AUTO_INCREMENT PRIMARY KEY, nom VARCHAR(60), fk_pays INT)",
		"INSERT INTO country VALUES (1, 'FR', 'FRA', 'France', 1)",
		"INSERT INTO company (nom, fk_pays) VALUES ('Acme', 1)",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	describe := func(q string) string {
		rows, err := edb.Query(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		c := &MySQLClient{database: "shop"}
		var parts []string
		for _, d := range c.buildColumnDefinitionsForRows(rows.Columns(), rows) {
			parts = append(parts, fmt.Sprintf("%s:%s.%s/%s.%s:%#x", d.name, d.schema, d.table, d.orgTable, d.orgName, d.flags&^(mysqlColumnFlagUnsigned|mysqlColumnFlagBlob)))
		}
		return strings.Join(parts, " ")
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT c.rowid, c.code, c.label, c.active, c.code_iso FROM country c",
			"rowid:shop.c/country.rowid:0x5003 code:shop.c/country.code:0x5005 label:shop.c/country.label:0x5005 active:shop.c/country.active:0x4001 code_iso:shop.c/country.code_iso:0x4008"},
		{"SELECT s.rowid, s.nom, c.code FROM company s LEFT JOIN country c ON c.rowid = s.fk_pays",
			"rowid:shop.s/company.rowid:0x4203 nom:shop.s/company.nom:0x0 code:shop.c/country.code:0x5004"},
		{"SELECT c.rowid, COUNT(*) AS n FROM country c GROUP BY c.rowid",
			"rowid:shop.c/country.rowid:0x5003 n:./.n:0x0"},
		{"SELECT c.rowid, c.code FROM country c GROUP BY c.rowid, c.code",
			"rowid:shop.c/country.rowid:0x5003 code:shop.c/country.code:0x5005"},
		{"SELECT c.code, COUNT(*) AS n FROM country c GROUP BY c.code",
			"code:shop.c/country.code:0x5005 n:./.n:0x0"},
		{"SELECT rowid + 1 AS r FROM country", "r:./.r:0x0"},
	} {
		if got := describe(tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}
