package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLSetOpEnumPrepareType: a set operation's ENUM/SET column beside
// NULLs is prepared as MySQL's ENUM/SET type (247/248) with decimals 31,
// as its type holder reports it; a plain ENUM column stays a STRING. A
// set operation's TEXT column has its branches' longest length in
// characters (TEXT UNION VARCHAR is 65,535: 1,048,560 bytes), and a
// MEDIUM_BLOB type in a prepare when a branch is a string function's
// result past 65,535 bytes.
func TestMySQLSetOpEnumPrepareType(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(t.Context(), "CREATE TABLE se (id INT, e ENUM('x','yy'), s SET('a','b'), t TEXT, v VARCHAR(5), tt TINYTEXT)"); err != nil {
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
	defs := prepare("SELECT e, s FROM se UNION SELECT NULL, NULL FROM se")
	defs = append(defs, prepare("SELECT e FROM se")...)
	want := []struct {
		typ      byte
		decimals byte
	}{{MySQLTypeEnum, 31}, {MySQLTypeSet, 31}, {MySQLTypeString, 0}}
	if len(defs) != len(want) {
		t.Fatalf("%d column definitions, want %d", len(defs), len(want))
	}
	for i, w := range want {
		if d := defs[i]; d.typ != w.typ || d.decimals != w.decimals {
			t.Errorf("%s: type %d decimals %d, want %d %d", d.name, d.typ, d.decimals, w.typ, w.decimals)
		}
	}
}

func TestMySQLSetOpTextLengths(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(t.Context(), "CREATE TABLE st (t TEXT, v VARCHAR(5), tt TINYTEXT)"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		sql    string
		typ    byte
		length uint32
	}{
		{"SELECT t FROM st UNION SELECT v FROM st", MySQLTypeBlob, 1048560},
		{"SELECT t FROM st UNION SELECT t FROM st", MySQLTypeBlob, 1048560},
		{"SELECT tt FROM st UNION SELECT v FROM st", MySQLTypeBlob, 4080},
		{"SELECT t FROM st UNION SELECT UPPER(t) FROM st", MySQLTypeMediumBlob, 1048560},
		{"SELECT t FROM st UNION SELECT CONCAT(t, t) FROM st", MySQLTypeMediumBlob, 2097120},
	} {
		client, conn := newTestClient(db)
		if err := client.handleStmtPrepare(c.sql); err != nil {
			t.Fatalf("prepare %s: %v", c.sql, err)
		}
		var defs []parsedColumnDefinition
		for _, p := range readWrittenPacketsForTest(t, conn.writeBuf.Bytes())[1:] {
			if len(p) > 0 && p[0] == 0x03 {
				defs = append(defs, parseColumnDefinitionForTest(t, p))
			}
		}
		if len(defs) != 1 || defs[0].typ != c.typ || defs[0].length != c.length {
			t.Errorf("%s: %+v, want type %d length %d", c.sql, defs, c.typ, c.length)
		}
	}
}

// TestMySQLWindowValuePrepareTypes: a window function returning its
// integer or YEAR column argument's value is prepared with the column's
// own type (FIRST_VALUE(tinyint) a TINY, LAG(int) a LONG), as MySQL's
// prepare response describes it, while the executed result reads the
// window's INT/BIGINT temporary field.
func TestMySQLWindowValuePrepareTypes(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(t.Context(), "CREATE TABLE wi (id INT PRIMARY KEY, ti TINYINT, si SMALLINT, mi MEDIUMINT, y YEAR)"); err != nil {
		t.Fatal(err)
	}
	client, conn := newTestClient(db)
	if err := client.handleStmtPrepare("SELECT FIRST_VALUE(ti) OVER w, MAX(si) OVER w, LAG(mi) OVER w, LAST_VALUE(id) OVER w, FIRST_VALUE(y) OVER w FROM wi WINDOW w AS (ORDER BY id)"); err != nil {
		t.Fatal(err)
	}
	var defs []parsedColumnDefinition
	for _, p := range readWrittenPacketsForTest(t, conn.writeBuf.Bytes())[1:] {
		if len(p) > 0 && p[0] == 0x03 {
			defs = append(defs, parseColumnDefinitionForTest(t, p))
		}
	}
	want := []struct {
		typ    byte
		length uint32
	}{{MySQLTypeTiny, 4}, {MySQLTypeShort, 6}, {MySQLTypeInt24, 9}, {MySQLTypeLong, 11}, {MySQLTypeYear, 4}}
	if len(defs) != len(want) {
		t.Fatalf("%d column definitions, want %d", len(defs), len(want))
	}
	for i, w := range want {
		if d := defs[i]; d.typ != w.typ || d.length != w.length {
			t.Errorf("%s: type %d length %d, want %d %d", d.name, d.typ, d.length, w.typ, w.length)
		}
	}
}
