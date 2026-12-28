package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLHybridBlobMetadata: MIN/MAX/ANY_VALUE and scalar subqueries
// of a TEXT column keep its BLOB type at four times its length, without
// BLOB_FLAG (only fields carry it), GROUP_CONCAT in a scalar subquery
// stays a LONG_BLOB, and JSON functions' text results are utf8mb4_bin
// (BINARY), JSON_PRETTY 268435456 bytes long, as MySQL 8.4 sends them.
func TestMySQLHybridBlobMetadata(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(t.Context(), "CREATE TABLE hb (id INT, t TEXT, lt LONGTEXT, s VARCHAR(5))"); err != nil {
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
	defs := prepare("SELECT MAX(t), ANY_VALUE(lt), (SELECT t FROM hb LIMIT 1), (SELECT GROUP_CONCAT(s) FROM hb), JSON_PRETTY(ANY_VALUE(s)) FROM hb")
	defs = append(defs, prepare("SELECT s->>'$', t FROM hb")...)
	want := []struct {
		typ    byte
		length uint32
		flags  uint16
	}{
		{MySQLTypeBlob, 1048560, 0},
		{MySQLTypeBlob, 4294967295, 0},
		{MySQLTypeBlob, 1048560, 0},
		{MySQLTypeLongBlob, 65536, 0},
		{MySQLTypeLongBlob, 268435456, mysqlColumnFlagBinary},
		{0, 0, mysqlColumnFlagBinary},
		{MySQLTypeBlob, 262140, mysqlColumnFlagBlob},
	}
	if len(defs) != len(want) {
		t.Fatalf("%d column definitions, want %d", len(defs), len(want))
	}
	for i, w := range want {
		d := defs[i]
		if w.typ != 0 && (d.typ != w.typ || d.length != w.length) {
			t.Errorf("%s: type %d length %d, want %d %d", d.name, d.typ, d.length, w.typ, w.length)
		}
		if got := d.flags & (mysqlColumnFlagBlob | mysqlColumnFlagBinary); got != w.flags {
			t.Errorf("%s: flags %#x, want %#x", d.name, got, w.flags)
		}
	}
}
