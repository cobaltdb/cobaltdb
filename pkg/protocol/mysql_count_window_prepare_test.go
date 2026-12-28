package protocol

import (
	"encoding/binary"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// COUNT(...) OVER (...) is BIGINT in MySQL 8.4.13 and 8.0.46 (LONGLONG,
// NOT NULL, signed, not binary: `mysql --column-type-info` prints "Type:
// LONGLONG ... Flags: NOT_NULL NUM" on both pins), also when the query
// returns no rows (#70). CobaltDB typed such a column from its values, so
// with no rows it was VAR_STRING. This reads the column definitions the
// COM_STMT_PREPARE response itself carries (before any execution), next to
// the ROW_NUMBER, SUM and aggregate COUNT controls.
func TestCountWindowPrepareMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		`CREATE TABLE dwe (id INT, v INT, w INT)`,
		`CREATE TABLE dwa (id INT, v INT, w INT)`,
		`INSERT INTO dwa VALUES (1,10,3),(2,20,1),(2,5,2),(3,15,4),(3,NULL,5)`,
		`CREATE VIEW dwv AS SELECT id, v + 0 AS v, w FROM dwe`,
	} {
		if _, err := db.Exec(t.Context(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	type col struct {
		name string
		typ  byte
	}
	cases := []struct {
		sql  string
		cols []col
	}{
		{`SELECT id, SUM(v) AS t, COUNT(*) OVER () AS n FROM dwe GROUP BY id`,
			[]col{{"id", MySQLTypeLong}, {"t", MySQLTypeNewDecimal}, {"n", MySQLTypeLongLong}}},
		{`SELECT d.id, COUNT(*) OVER () AS n FROM (SELECT id, v, w FROM dwe) d`,
			[]col{{"id", MySQLTypeLong}, {"n", MySQLTypeLongLong}}},
		{`SELECT id, COUNT(v) OVER () AS n FROM dwe`,
			[]col{{"id", MySQLTypeLong}, {"n", MySQLTypeLongLong}}},
		{`SELECT id, COUNT(v) OVER () AS n FROM dwv`,
			[]col{{"id", MySQLTypeLong}, {"n", MySQLTypeLongLong}}},
		{`SELECT COUNT(*) OVER () FROM dwe`,
			[]col{{"COUNT(*) OVER ()", MySQLTypeLongLong}}},
		{`SELECT id, COUNT(*) OVER (PARTITION BY id) AS n, COUNT(v) OVER (ORDER BY w) AS c FROM dwa ORDER BY w`,
			[]col{{"id", MySQLTypeLong}, {"n", MySQLTypeLongLong}, {"c", MySQLTypeLongLong}}},
		{`SELECT id, COUNT(NULL) OVER () AS n FROM dwa`,
			[]col{{"id", MySQLTypeLong}, {"n", MySQLTypeLongLong}}},
		{`SELECT id, ROW_NUMBER() OVER () AS r, SUM(v) OVER () AS s, COUNT(*) OVER () AS c FROM dwe`,
			[]col{{"id", MySQLTypeLong}, {"r", MySQLTypeLongLong}, {"s", MySQLTypeNewDecimal}, {"c", MySQLTypeLongLong}}},
		{`SELECT id, COUNT(*) AS c FROM dwe GROUP BY id`,
			[]col{{"id", MySQLTypeLong}, {"c", MySQLTypeLongLong}}},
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
		numCols := int(binary.LittleEndian.Uint16(packets[0][5:]))
		numParams := int(binary.LittleEndian.Uint16(packets[0][7:]))
		if numCols != len(tc.cols) || numParams != 0 {
			t.Errorf("prepare %s: %d columns, %d params, want %d, 0", tc.sql, numCols, numParams, len(tc.cols))
			continue
		}
		if len(packets) < 1+numCols {
			t.Errorf("prepare %s: %d packets", tc.sql, len(packets))
			continue
		}
		for i, want := range tc.cols {
			def := parseColumnDefinitionForTest(t, packets[1+i])
			if def.name != want.name || def.typ != want.typ {
				t.Errorf("prepare %s: column %d = %q type %d, want %q type %d", tc.sql, i, def.name, def.typ, want.name, want.typ)
				continue
			}
			if want.typ != MySQLTypeLongLong || want.name == "r" {
				continue
			}
			// COUNT, as a window or an aggregate: NOT NULL, signed, a
			// number (binary charset). MySQL 8.4's prepare response flags
			// it BINARY (0x81) before planning the temporary table that
			// drops the flag from the executed result's metadata.
			if def.flags&mysqlColumnFlagNotNull == 0 || def.flags&mysqlColumnFlagUnsigned != 0 || def.flags&mysqlColumnFlagBinary == 0 || def.charset != mysqlCharsetBinary {
				t.Errorf("prepare %s: column %q flags %#x charset %d, want NOT NULL signed BINARY, charset 63", tc.sql, def.name, def.flags, def.charset)
			}
		}
	}
}
