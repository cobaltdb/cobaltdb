package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLIntegerDisplayLengths: integer expressions carry MySQL's
// display lengths (precision plus a sign position), JSON results MySQL's
// JSON lengths and character sets, GROUP_CONCAT its BLOB length, and an
// INT UNSIGNED column next to a signed value is an int.
func TestMySQLIntegerDisplayLengths(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(t.Context(), "CREATE TABLE dl (v INT, t TINYINT, u INT UNSIGNED, s VARCHAR(5), j JSON)"); err != nil {
		t.Fatal(err)
	}
	prepare := func(sql string) []parsedColumnDefinition {
		client, conn := newTestClient(db)
		if err := client.handleStmtPrepare(sql); err != nil {
			t.Fatalf("prepare %s: %v", sql, err)
		}
		var defs []parsedColumnDefinition
		for _, p := range readWrittenPacketsForTest(t, conn.writeBuf.Bytes())[1:] {
			if len(p) > 0 && p[0] == 0x03 {
				defs = append(defs, parseColumnDefinitionForTest(t, p))
			}
		}
		return defs
	}
	sql := "SELECT 1, v + 1, v * v, -t, ~t, COUNT(*), LENGTH(s), MONTH(NOW()), IF(v, 1, 0), IFNULL(v, 0), COALESCE(u, 0), JSON_ARRAY(1), j, GROUP_CONCAT(s) FROM dl"
	defs := prepare(sql)
	want := []uint32{2, 12, 21, 4, 21, 21, 10, 3, 2, 11, 10, 4294967292, 4294967295, 65536}
	if len(defs) != len(want) {
		t.Fatalf("%d column definitions, want %d", len(defs), len(want))
	}
	for i, w := range want {
		if defs[i].length != w {
			t.Errorf("%s: length %d, want %d", defs[i].name, defs[i].length, w)
		}
	}
	if defs[10].typ != MySQLTypeLongLong || defs[10].flags&mysqlColumnFlagUnsigned != 0 {
		t.Errorf("COALESCE(u, 0): type %d flags %#x, want a signed LONGLONG", defs[10].typ, defs[10].flags)
	}
	if defs[11].charset == mysqlCharsetBinary || defs[12].charset != mysqlCharsetBinary {
		t.Errorf("JSON charsets %d, %d: want the results' for an expression, binary for a column", defs[11].charset, defs[12].charset)
	}
	if defs[13].typ != MySQLTypeLongBlob {
		t.Errorf("GROUP_CONCAT: type %d, want LONG_BLOB", defs[13].typ)
	}
}
