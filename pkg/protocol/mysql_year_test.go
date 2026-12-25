package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	_ "github.com/go-sql-driver/mysql"
)

// YEAR columns are sent as MYSQL_TYPE_YEAR, zero-filled to four digits in
// text results (YEAR 0 is 0000), and the strings '0' and '00' store 2000,
// as in MySQL; the column was a plain integer that printed 0. MIN/MAX of
// a YEAR column stay plain numbers.
func TestMySQLYearColumn(t *testing.T) {
	db, err := engine.Open(":memory:", engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := NewMySQLServer(db, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, q := range []string{
		"CREATE TABLE y (id INT PRIMARY KEY, yr YEAR)",
		"INSERT INTO y VALUES (1, 24), (2, 99), (3, 2024), (4, 0), (5, '0'), (6, '00')",
	} {
		if _, err := c.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	rows, err := c.QueryContext(ctx, "SELECT yr FROM y ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	types, _ := rows.ColumnTypes()
	if got := types[0].DatabaseTypeName(); got != "YEAR" {
		t.Errorf("column type = %s, want YEAR", got)
	}
	got := ""
	for rows.Next() {
		var s sql.RawBytes
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		got += string(s) + ";"
	}
	rows.Close()
	// go-sql-driver reads integer-typed text as numbers; the zero fill is
	// checked below on the formatter.
	if want := "2024;1999;2024;0;2000;2000;"; got != want {
		t.Errorf("years = %q, want %q", got, want)
	}
	var lo, hi string
	if err := c.QueryRowContext(ctx, "SELECT MIN(yr), MAX(yr) FROM y").Scan(&lo, &hi); err != nil {
		t.Fatal(err)
	}
	if lo != "0" || hi != "2024" {
		t.Errorf("MIN/MAX = %s, %s, want 0, 2024", lo, hi)
	}
}

func TestFormatYears(t *testing.T) {
	defs := []mysqlColumnDefinition{{typ: MySQLTypeLong}, {typ: MySQLTypeYear, flags: mysqlColumnFlagZerofill}, {typ: MySQLTypeYear}}
	if typ, _, _, _, flags := mysqlColumnTypeForSQL("YEAR"); typ != MySQLTypeYear || flags&mysqlColumnFlagZerofill == 0 {
		t.Errorf("YEAR maps to type %d flags %x", typ, flags)
	}
	// MIN/MAX of YEAR(d) is a YEAR without ZEROFILL, written as is.
	if typ, _, _, _, flags := mysqlColumnTypeForSQL("YEAR UNSIGNED"); typ != MySQLTypeYear || flags != mysqlColumnFlagUnsigned {
		t.Errorf("YEAR UNSIGNED maps to type %d flags %x", typ, flags)
	}
	row := []interface{}{int64(0), int64(0), int64(0)}
	formatYears(row, yearColumns(defs))
	if row[0] != int64(0) || row[1] != "0000" || row[2] != int64(0) {
		t.Errorf("row = %v, want [0 0000 0]", row)
	}
	row = []interface{}{int64(1), int64(2024), int64(2024)}
	formatYears(row, yearColumns(defs))
	if row[1] != int64(2024) {
		t.Errorf("2024 = %v", row[1])
	}
}
