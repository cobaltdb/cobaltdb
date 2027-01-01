package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestMySQLInformationSchemaWireMetadata: a column of an
// information_schema table read as it is goes out with the metadata
// MySQL 8.4 sends for it (engine.WireColumn, generated from a server):
// a view field names information_schema and the view, an expression
// column (ROUTINE_DEFINITION) no database, decimals 31 and no BLOB flag,
// temporal columns are in the result character set, four bytes a
// character, and a LONGTEXT is a BLOB of 4294967295. Joins and SHOW
// statements keep the engine's own metadata, as MySQL describes them
// otherwise.
func TestMySQLInformationSchemaWireMetadata(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	sess := engine.NewSession()
	ctx := engine.WithSession(t.Context(), sess)
	for _, sql := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY, a INT)",
		"CREATE PROCEDURE p(IN x INT) SELECT x",
	} {
		if _, err := edb.Exec(ctx, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	defsOf := func(cl *MySQLClient, sql string) []mysqlColumnDefinition {
		t.Helper()
		rows, err := edb.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		return cl.buildColumnDefinitionsForRows(rows.Columns(), rows)
	}
	cl := &MySQLClient{database: "d"}

	defs := defsOf(cl, "SELECT ROUTINE_DEFINITION, CREATED FROM information_schema.ROUTINES")
	if d := defs[0]; d.schema != "" || d.table != "routines" || d.orgTable != "ROUTINES" || d.typ != MySQLTypeBlob ||
		d.length != 4294967295 || d.decimals != 31 || d.flags != mysqlColumnFlagBinary {
		t.Errorf("ROUTINE_DEFINITION: %+v", d)
	}
	if d := defs[1]; d.schema != "information_schema" || d.typ != MySQLTypeTimestamp || d.length != 76 ||
		d.charset != mysqlCharsetUTF8GeneralCI || d.flags != mysqlColumnFlagNotNull|mysqlColumnFlagBinary|mysqlColumnFlagNoDefault {
		t.Errorf("CREATED: %+v", d)
	}

	defs = defsOf(cl, "SELECT c.COLUMN_TYPE, c.TABLE_NAME FROM information_schema.COLUMNS c WHERE c.TABLE_NAME = 't'")
	if d := defs[0]; d.schema != "information_schema" || d.table != "c" || d.orgTable != "COLUMNS" || d.typ != MySQLTypeBlob ||
		d.length != 67108860 || d.flags != mysqlColumnFlagNotNull|mysqlColumnFlagBlob|mysqlColumnFlagBinary|mysqlColumnFlagNoDefault {
		t.Errorf("COLUMN_TYPE: %+v", d)
	}
	if d := defs[1]; d.length != 256 || d.flags&mysqlColumnFlagPartKey == 0 {
		t.Errorf("TABLE_NAME: %+v", d)
	}

	// Joins and SHOW: no information_schema metadata.
	defs = defsOf(cl, "SELECT c.COLUMN_NAME FROM information_schema.COLUMNS c LEFT JOIN information_schema.TABLES x ON x.TABLE_NAME = c.TABLE_NAME")
	if d := defs[0]; d.orgTable != "" || d.flags&mysqlColumnFlagPartKey != 0 {
		t.Errorf("joined COLUMN_NAME: %+v", d)
	}
	defs = defsOf(cl, "SHOW TABLES")
	if d := defs[0]; d.schema != "" || d.flags&mysqlColumnFlagPartKey != 0 {
		t.Errorf("SHOW TABLES: %+v", d)
	}

	// latin1 results: lengths a byte a character, a capped one capped.
	if _, err := edb.Exec(ctx, "SET NAMES latin1"); err != nil {
		t.Fatal(err)
	}
	cl = &MySQLClient{database: "d", session: sess}
	defs = defsOf(cl, "SELECT DATA_TYPE, COLUMN_TYPE FROM information_schema.COLUMNS")
	cl.resultConversionFor(defs)
	if d := defs[0]; d.typ != MySQLTypeLongBlob || d.length != 50331645 {
		t.Errorf("latin1 DATA_TYPE: %+v", d)
	}
	if d := defs[1]; d.length != 16777215 {
		t.Errorf("latin1 COLUMN_TYPE: %+v", d)
	}
	defs = defsOf(cl, "SELECT ATTRIBUTE FROM information_schema.USER_ATTRIBUTES")
	cl.resultConversionFor(defs)
	if d := defs[0]; d.typ != MySQLTypeLongBlob || d.length != 4294967295 {
		t.Errorf("latin1 ATTRIBUTE: %+v", d)
	}
}
