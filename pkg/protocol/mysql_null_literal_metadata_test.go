package protocol

import (
	"encoding/binary"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// A bare NULL select item, aliased or not, is MySQL's NULL column type
// (#89): `mysql --column-type-info` prints "Type: NULL Collation: binary
// (63) Length: 0 Decimals: 0 Flags: BINARY NUM" on MySQL 8.4.13 and
// 8.0.46, with and without rows (NUM is set by the client library for
// numeric types, NULL included; the server sends BINARY). CobaltDB sent
// VAR_STRING, since the column has no declared type and no value. This
// reads the column definitions of the COM_STMT_PREPARE response and of a
// COM_QUERY result, next to typed controls.
func TestNullLiteralColumnMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		`CREATE TABLE dwn (id INT, v INT, w INT)`,
		`INSERT INTO dwn VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
	} {
		if _, err := db.Exec(t.Context(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	type col struct {
		name string
		typ  byte
	}
	null := func(name string) col { return col{name, MySQLTypeNull} }
	cases := []struct {
		sql  string
		cols []col
	}{
		{`SELECT NULL`, []col{null("NULL")}},
		{`SELECT NULL AS n`, []col{null("n")}},
		{`SELECT NULL FROM dwn GROUP BY dwn.v ORDER BY dwn.v`, []col{null("NULL")}},
		{`SELECT NULL AS n FROM dwn WHERE id > 99`, []col{null("n")}},
		{`SELECT id, NULL AS n, v FROM dwn ORDER BY id, v`, []col{{"id", MySQLTypeLong}, null("n"), {"v", MySQLTypeLong}}},
		{`SELECT NULL, COUNT(*) FROM dwn`, []col{null("NULL"), {"COUNT(*)", MySQLTypeLongLong}}},
		{`SELECT x.*, NULL FROM (SELECT v, w FROM dwn) x GROUP BY x.v, x.w ORDER BY 1`, []col{{"v", MySQLTypeLong}, {"w", MySQLTypeLong}, null("NULL")}},
		{`SELECT x.*, NULL AS n FROM (SELECT v, w FROM dwn WHERE v > 99) x GROUP BY x.v, x.w`, []col{{"v", MySQLTypeLong}, {"w", MySQLTypeLong}, null("n")}},
		{`WITH c AS (SELECT v FROM dwn) SELECT c.v, NULL FROM c ORDER BY 1 LIMIT 2`, []col{{"v", MySQLTypeLong}, null("NULL")}},
		// Controls MySQL types otherwise.
		{`SELECT NULL UNION SELECT 1`, []col{{"NULL", MySQLTypeLongLong}}},
		{`SELECT CAST(NULL AS SIGNED)`, []col{{"CAST(NULL AS SIGNED)", MySQLTypeLongLong}}},
		{`SELECT COALESCE(NULL, 1)`, []col{{"COALESCE(NULL, 1)", MySQLTypeLongLong}}},
		{`SELECT v FROM dwn WHERE v IS NULL`, []col{{"v", MySQLTypeLong}}},
	}
	check := func(how, sql string, defs []parsedColumnDefinition, want []col) {
		t.Helper()
		if len(defs) != len(want) {
			t.Errorf("%s %s: %d columns, want %d", how, sql, len(defs), len(want))
			return
		}
		for i, w := range want {
			def := defs[i]
			if def.name != w.name || def.typ != w.typ {
				t.Errorf("%s %s: column %d = %q type %d, want %q type %d", how, sql, i, def.name, def.typ, w.name, w.typ)
				continue
			}
			if w.typ == MySQLTypeNull && (def.charset != mysqlCharsetBinary || def.length != 0 || def.decimals != 0 || def.flags != mysqlColumnFlagBinary) {
				t.Errorf("%s %s: column %q charset %d length %d decimals %d flags %#x, want 63, 0, 0, BINARY", how, sql, def.name, def.charset, def.length, def.decimals, def.flags)
			}
		}
	}
	for _, tc := range cases {
		client, conn := newTestClient(db)
		if err := client.handleStmtPrepare(tc.sql); err != nil {
			t.Fatalf("prepare %s: %v", tc.sql, err)
		}
		packets := readWrittenPacketsForTest(t, conn.writeBuf.Bytes())
		if len(packets) == 0 || packets[0][0] != 0x00 || len(packets[0]) < 9 {
			t.Errorf("prepare %s: no prepare OK packet (%q)", tc.sql, conn.writeBuf.String())
			continue
		}
		n := int(binary.LittleEndian.Uint16(packets[0][5:]))
		if len(packets) < 1+n {
			t.Errorf("prepare %s: %d packets for %d columns", tc.sql, len(packets), n)
			continue
		}
		defs := make([]parsedColumnDefinition, n)
		for i := range defs {
			defs[i] = parseColumnDefinitionForTest(t, packets[1+i])
		}
		check("prepare", tc.sql, defs, tc.cols)

		client, conn = newTestClient(db)
		if err := client.handleQuery(tc.sql); err != nil {
			t.Fatalf("query %s: %v", tc.sql, err)
		}
		packets = readWrittenPacketsForTest(t, conn.writeBuf.Bytes())
		if len(packets) == 0 || packets[0][0] == 0xff {
			t.Errorf("query %s: no result (%q)", tc.sql, conn.writeBuf.String())
			continue
		}
		n = int(packets[0][0])
		if len(packets) < 1+n {
			t.Errorf("query %s: %d packets for %d columns", tc.sql, len(packets), n)
			continue
		}
		defs = make([]parsedColumnDefinition, n)
		for i := range defs {
			defs[i] = parseColumnDefinitionForTest(t, packets[1+i])
		}
		check("query", tc.sql, defs, tc.cols)
	}
}
