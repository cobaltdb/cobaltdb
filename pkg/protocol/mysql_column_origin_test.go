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
			"rowid:shop.c/country.rowid:0x5003 n:./.n:0x81"},
		{"SELECT c.rowid, c.code FROM country c GROUP BY c.rowid, c.code",
			"rowid:shop.c/country.rowid:0x5003 code:shop.c/country.code:0x5005"},
		{"SELECT c.code, COUNT(*) AS n FROM country c GROUP BY c.code",
			"code:shop.c/country.code:0x5005 n:./.n:0x81"},
		{"SELECT rowid + 1 AS r FROM country", "r:./.r:0x81"}, // NOT_NULL: rowid is NOT NULL; BINARY: computed
		{"SELECT rowid / 2 AS r FROM country", "r:./.r:0x80"}, // NULL on a zero divisor
	} {
		if got := describe(tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
}

// Character columns are declared with MySQL's type and byte length:
// VARCHAR(n) as VAR_STRING of n*4 bytes, CHAR(n) as STRING, TEXT types as
// BLOB with a text character set, ENUM/SET as STRING with their flag. They
// all went out as VAR_STRING of 65535 bytes in utf8mb3, so Connector/J
// gave every one a precision of 21845. Expected values are MySQL 8.4's
// (UPPER(v) has v's length).
func TestDeclaredCharacterColumnTypes(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	for _, s := range []string{
		"CREATE TABLE ch (v VARCHAR(80), c CHAR(8), t TEXT, tt TINYTEXT, lt LONGTEXT, e ENUM('new','paid','sent'), st SET('a','bb'))",
		"INSERT INTO ch VALUES ('x', 'y', 'z', 'w', 'u', 'paid', 'a,bb')",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := edb.Query(t.Context(), "SELECT v, c, t, tt, lt, e, st, UPPER(v) FROM ch")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for _, d := range (&MySQLClient{}).buildColumnDefinitionsForRows(rows.Columns(), rows) {
		got = append(got, fmt.Sprintf("%s:%#x/%d/%d/%#x", d.name, d.typ, d.charset, d.length, d.flags&(mysqlColumnFlagBlob|mysqlColumnFlagEnum|mysqlColumnFlagSet)))
	}
	want := "v:0xfd/45/320/0x0 c:0xfe/45/32/0x0 t:0xfc/45/262140/0x10 tt:0xfc/45/1020/0x10 lt:0xfc/45/4294967295/0x10 e:0xfe/45/16/0x100 st:0xfe/45/16/0x800 UPPER(v):0xfd/45/320/0x0"
	if g := strings.Join(got, " "); g != want {
		t.Errorf("got  %s\nwant %s", g, want)
	}
}

func TestSTAsTextExpressionWireTypeLongBlob(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	rows, err := edb.Query(t.Context(), "SELECT ST_AsText(ST_Union(ST_GeomFromText('LINESTRING(0 0,1 0)'), ST_GeomFromText('LINESTRING(1 0,2 0)')))")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := (&MySQLClient{}).buildColumnDefinitionsForRows(rows.Columns(), rows)
	if len(defs) != 1 {
		t.Fatalf("len(defs) = %d, want 1", len(defs))
	}
	if defs[0].typ != MySQLTypeLongBlob {
		t.Fatalf("ST_AsText wire type = %#x, want MySQLTypeLongBlob (%#x)", defs[0].typ, MySQLTypeLongBlob)
	}
}
