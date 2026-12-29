package protocol

import (
	"encoding/binary"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// SUM and AVG windows over a grouped MIN/MAX of an integer column are
// DECIMAL in MySQL 8.4.13 and 8.0.46, like SUM/AVG of the integer
// itself: SUM(MAX(w)) OVER (...) of an INT is NEWDECIMAL length 33 with
// 0 decimals and AVG(MAX(w)) OVER (...) length 16 with 4 decimals
// (`mysql --column-type-info` prints "Flags: NUM" on both pins, with
// rows and without). MySQL's reference: "The SUM() and AVG() functions
// return a DECIMAL value for exact-value arguments (integer or
// DECIMAL)" (https://dev.mysql.com/doc/refman/8.4/en/aggregate-functions.html).
// CobaltDB left MAX(w)'s scale unknown, so the window was typed from its
// values: BIGINT or DOUBLE, VAR_STRING with no rows and in every
// COM_STMT_PREPARE response (#66). This reads the column definitions of
// the prepare response itself, next to DECIMAL, DOUBLE, COUNT and plain
// window controls.
func TestGroupedAggregateWindowPrepareMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, s := range []string{
		`CREATE TABLE gaw (id INT, w INT, b BIGINT, s SMALLINT, d DOUBLE, x DECIMAL(5,2))`,
		`CREATE TABLE gawe (id INT, w INT, b BIGINT, s SMALLINT, d DOUBLE, x DECIMAL(5,2))`,
		`INSERT INTO gaw VALUES (1,3,30,2,1.5,1.25),(1,4,40,5,2.5,2.50),(2,7,70,1,0.5,3.75),(3,NULL,NULL,NULL,NULL,NULL)`,
	} {
		if _, err := db.Exec(t.Context(), s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	type col struct {
		name     string
		typ      byte
		length   uint32 // 0: not checked
		decimals byte
	}
	long := col{"id", MySQLTypeLong, 11, 0}
	cases := []struct {
		sql  string
		cols []col
	}{
		{`SELECT id, SUM(MAX(w)) OVER (ORDER BY id) AS r FROM gaw GROUP BY id`,
			[]col{long, {"r", MySQLTypeNewDecimal, 33, 0}}},
		{`SELECT id, SUM(MAX(w)) OVER (ORDER BY id) AS r FROM gawe GROUP BY id`,
			[]col{long, {"r", MySQLTypeNewDecimal, 33, 0}}},
		{`SELECT id, AVG(MAX(w)) OVER (ORDER BY id) AS r FROM gawe GROUP BY id`,
			[]col{long, {"r", MySQLTypeNewDecimal, 16, 4}}},
		{`SELECT id, SUM(MIN(w)) OVER () AS r, AVG(MIN(w)) OVER () AS a FROM gawe GROUP BY id`,
			[]col{long, {"r", MySQLTypeNewDecimal, 33, 0}, {"a", MySQLTypeNewDecimal, 16, 4}}},
		{`SELECT id, SUM(MAX(b)) OVER () AS r, AVG(MAX(b)) OVER () AS a, SUM(MAX(s)) OVER () AS q FROM gawe GROUP BY id`,
			[]col{long, {"r", MySQLTypeNewDecimal, 42, 0}, {"a", MySQLTypeNewDecimal, 25, 4}, {"q", MySQLTypeNewDecimal, 28, 0}}},
		// Controls: exact DECIMAL inputs, plain integer windows, COUNT
		// windows and the grouped MAX itself keep their types.
		{`SELECT id, SUM(MAX(x)) OVER () AS r, AVG(MAX(x)) OVER () AS a FROM gawe GROUP BY id`,
			[]col{long, {"r", MySQLTypeNewDecimal, 29, 2}, {"a", MySQLTypeNewDecimal, 11, 6}}},
		{`SELECT id, SUM(w) OVER () AS s, AVG(w) OVER () AS a FROM gawe`,
			[]col{long, {"s", MySQLTypeNewDecimal, 33, 0}, {"a", MySQLTypeNewDecimal, 16, 4}}},
		{`SELECT id, MAX(w) AS m, COUNT(*) OVER () AS c FROM gawe GROUP BY id`,
			[]col{long, {"m", MySQLTypeLong, 11, 0}, {"c", MySQLTypeLongLong, 0, 0}}},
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
		if numCols != len(tc.cols) || numParams != 0 || len(packets) < 1+numCols {
			t.Errorf("prepare %s: %d columns, %d params, %d packets, want %d, 0", tc.sql, numCols, numParams, len(packets), len(tc.cols))
			continue
		}
		for i, want := range tc.cols {
			def := parseColumnDefinitionForTest(t, packets[1+i])
			if def.name != want.name || def.typ != want.typ || (want.length != 0 && (def.length != want.length || def.decimals != want.decimals)) {
				t.Errorf("prepare %s: column %d = %q type %d length %d decimals %d, want %q type %d length %d decimals %d",
					tc.sql, i, def.name, def.typ, def.length, def.decimals, want.name, want.typ, want.length, want.decimals)
				continue
			}
			if want.typ != MySQLTypeNewDecimal {
				continue
			}
			// Nullable, signed, a number (binary charset). MySQL 8.4's
			// prepare response flags it BINARY (0x80); the executed
			// result, read from the window's temporary table, does not.
			if def.flags&(mysqlColumnFlagNotNull|mysqlColumnFlagUnsigned) != 0 || def.flags&mysqlColumnFlagBinary == 0 || def.charset != mysqlCharsetBinary {
				t.Errorf("prepare %s: column %q flags %#x charset %d, want nullable signed BINARY, charset 63", tc.sql, def.name, def.flags, def.charset)
			}
		}
	}
}
