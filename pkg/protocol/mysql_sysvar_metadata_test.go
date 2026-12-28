package protocol

import (
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSystemVariableColumnMetadata pins MySQL 8.4's result metadata of
// system variables (nullable; a switch LONGLONG(1), integers LONGLONG(21)
// with their sign, DOUBLE(23,6), strings VAR_STRING of 21845 characters)
// and the decimals 31 of computed strings.
func TestSystemVariableColumnMetadata(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	sess := engine.NewSession()
	sess.SetSystemVariable("autocommit", int64(1))
	ctx := engine.WithSession(t.Context(), sess)
	rows, err := edb.Query(ctx, "SELECT @@autocommit, @@max_connections, @@innodb_buffer_pool_size, @@long_query_time, @@sql_mode, 'abc', CONCAT('a', 'b')")
	if err != nil {
		t.Fatal(err)
	}
	cl := &MySQLClient{database: "d"}
	defs := cl.buildColumnDefinitionsForRows(rows.Columns(), rows)
	_ = rows.Close()
	want := []struct {
		typ      byte
		length   uint32
		decimals byte
		unsigned bool
	}{
		{MySQLTypeLongLong, 1, 0, false},
		{MySQLTypeLongLong, 21, 0, true},
		{MySQLTypeLongLong, 21, 0, false},
		{MySQLTypeDouble, 23, 6, false},
		{MySQLTypeVarString, 21845 * 4, 31, false},
		{MySQLTypeVarString, 12, 31, false},
		{MySQLTypeVarString, 0, 31, false},
	}
	for i, w := range want {
		d := defs[i]
		if d.typ != w.typ || (w.length != 0 && d.length != w.length) || d.decimals != w.decimals ||
			(d.flags&mysqlColumnFlagUnsigned != 0) != w.unsigned {
			t.Errorf("column %d: type %d length %d decimals %d flags %x, want %+v", i, d.typ, d.length, d.decimals, d.flags, w)
		}
		if i < 5 && d.flags&mysqlColumnFlagNotNull != 0 {
			t.Errorf("column %d: a system variable is nullable", i)
		}
	}
}

// TestPredicateColumnLength pins MySQL 8.4's display length of truth
// values (LONGLONG of length 1; STRCMP and INTERVAL 2), not BIGINT's 20.
func TestPredicateColumnLength(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	if _, err := edb.Exec(t.Context(), "CREATE TABLE pl (id INT PRIMARY KEY, n INT, k VARCHAR(5))"); err != nil {
		t.Fatal(err)
	}
	if _, err := edb.Exec(t.Context(), "INSERT INTO pl VALUES (1, 1, 'a')"); err != nil {
		t.Fatal(err)
	}
	rows, err := edb.Query(t.Context(), "SELECT n IS NULL, n = 1, n IN (1, 2), k LIKE 'a%', NOT n, n AND 1, TRUE, n IS TRUE, STRCMP(k, 'a'), INTERVAL(n, 1, 2), n + 1 FROM pl")
	if err != nil {
		t.Fatal(err)
	}
	cl := &MySQLClient{database: "d"}
	defs := cl.buildColumnDefinitionsForRows(rows.Columns(), rows)
	_ = rows.Close()
	want := []uint32{1, 1, 1, 1, 1, 1, 1, 1, 2, 2, 0}
	for i, w := range want {
		if defs[i].typ != MySQLTypeLongLong || (w != 0 && defs[i].length != w) || (w == 0 && defs[i].length < 3) {
			t.Errorf("column %d: type %d length %d, want LONGLONG of length %d", i, defs[i].typ, defs[i].length, w)
		}
	}
}

// TestUserVariableColumnMetadata pins MySQL 8.4's metadata of user
// variables: nullable, an integer LONGLONG of length 21 (UNSIGNED past
// BIGINT).
func TestUserVariableColumnMetadata(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	sess := engine.NewSession()
	ctx := engine.WithSession(t.Context(), sess)
	if _, err := edb.Exec(ctx, "SET @i = -7, @u = 18446744073709551615, @f = 1e0, @s = 'abc'"); err != nil {
		t.Fatal(err)
	}
	rows, err := edb.Query(ctx, "SELECT @i, @u, @f, @s")
	if err != nil {
		t.Fatal(err)
	}
	cl := &MySQLClient{database: "d"}
	defs := cl.buildColumnDefinitionsForRows(rows.Columns(), rows)
	_ = rows.Close()
	for i, d := range defs {
		if d.flags&mysqlColumnFlagNotNull != 0 {
			t.Errorf("column %d: a user variable is nullable", i)
		}
	}
	if defs[0].typ != MySQLTypeLongLong || defs[0].length != 21 || defs[0].flags&mysqlColumnFlagUnsigned != 0 {
		t.Errorf("@i: type %d length %d flags %x", defs[0].typ, defs[0].length, defs[0].flags)
	}
	if defs[1].typ != MySQLTypeLongLong || defs[1].length != 21 || defs[1].flags&mysqlColumnFlagUnsigned == 0 {
		t.Errorf("@u: type %d length %d flags %x", defs[1].typ, defs[1].length, defs[1].flags)
	}
}

// TestUserVariableAssignmentMetadata pins that `@x := e` has e's type and
// nullability, as in MySQL: a literal is NOT NULL, 1.5 a DECIMAL.
func TestUserVariableAssignmentMetadata(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	ctx := engine.WithSession(t.Context(), engine.NewSession())
	rows, err := edb.Query(ctx, "SELECT @y := 'ab', @z := 1.5")
	if err != nil {
		t.Fatal(err)
	}
	cl := &MySQLClient{database: "d"}
	defs := cl.buildColumnDefinitionsForRows(rows.Columns(), rows)
	_ = rows.Close()
	for i, d := range defs {
		if d.flags&mysqlColumnFlagNotNull == 0 {
			t.Errorf("column %d: @x := literal is NOT NULL", i)
		}
	}
	if defs[0].typ != MySQLTypeVarString || defs[0].length != 8 { // 2 characters of utf8mb4
		t.Errorf("@y := 'ab': type %d length %d", defs[0].typ, defs[0].length)
	}
	if defs[1].typ != MySQLTypeNewDecimal || defs[1].decimals != 1 {
		t.Errorf("@z := 1.5: type %d decimals %d", defs[1].typ, defs[1].decimals)
	}
}
