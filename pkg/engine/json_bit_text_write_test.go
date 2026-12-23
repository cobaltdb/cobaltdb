package engine

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func mysqlWriteSession(t *testing.T) (*DB, context.Context) {
	t.Helper()
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	return db, WithSession(context.Background(), sess)
}

func queryRowsText(t *testing.T, db *DB, ctx context.Context, q string) string {
	t.Helper()
	rows, err := db.Query(ctx, q)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var out []string
	cols := len(rows.Columns())
	for rows.Next() {
		vals := make([]interface{}, cols)
		ptrs := make([]interface{}, cols)
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		parts := make([]string, cols)
		for i, v := range vals {
			if b, ok := v.([]byte); ok {
				v = string(b)
			}
			parts[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(parts, ","))
	}
	return strings.Join(out, " ")
}

func execAll(t *testing.T, db *DB, ctx context.Context, qs ...string) {
	t.Helper()
	for _, q := range qs {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
}

// Temporal values and binary strings written to a JSON column over the
// MySQL protocol are refused as MySQL refuses them: NOW() and (SELECT d
// FROM s) are 3140 "not a JSON text, may need CAST", and so is (SELECT
// 1); a DATE column copied in is its text, which does not parse; a hex
// literal and a BLOB column are 3144; (SELECT '[1]') is JSON text.
func TestJSONColumnRefusesTemporalAndBinary(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE s (id INT PRIMARY KEY, d DATE, b BLOB)",
		"INSERT INTO s VALUES (1, '2024-01-05', '{}')",
		"CREATE TABLE j (id INT AUTO_INCREMENT PRIMARY KEY, c JSON)")
	for _, q := range []string{
		"INSERT INTO j (c) VALUES (NOW())",
		"INSERT INTO j (c) VALUES (CURDATE())",
		"INSERT INTO j (c) VALUES (TIME('10:00:00'))",
		"INSERT INTO j (c) SELECT DATE(d) FROM s",
		"INSERT INTO j (c) VALUES ((SELECT d FROM s))",
		"INSERT INTO j (c) VALUES ((SELECT 1))",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "may need CAST") {
			t.Errorf("%s: %v, want 3140", q, err)
		}
	}
	if _, err := db.Exec(ctx, "INSERT INTO j (c) SELECT d FROM s"); err == nil || !strings.Contains(err.Error(), "The document root must not be followed by other values") {
		t.Errorf("DATE column: %v, want RapidJSON's 3140", err)
	}
	for _, q := range []string{
		"INSERT INTO j (c) VALUES (x'7b7d')",
		"INSERT INTO j (c) SELECT b FROM s",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "CHARACTER SET 'binary'") {
			t.Errorf("%s: %v, want 3144", q, err)
		}
	}
	execAll(t, db, ctx,
		"INSERT INTO j (c) VALUES ((SELECT '[1]'))",
		"INSERT INTO j (c) SELECT CAST(d AS JSON) FROM s")
	if got := queryRowsText(t, db, ctx, "SELECT c FROM j ORDER BY id"); got != `[1] "2024-01-05"` {
		t.Errorf("got %s", got)
	}
}

// A FLOAT or DOUBLE value written to a TEXT column takes MySQL's text: a
// FLOAT column copied in is its six-digit text (Field_float::val_str), a
// DOUBLE column its my_gcvt text, any other DOUBLE value String::set_real's
// my_gcvt in 22 characters.
func TestDoubleIntoTextColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE f (id INT PRIMARY KEY, x FLOAT, d DOUBLE)",
		"INSERT INTO f VALUES (1, 1.2345678e-5, 1.2345678e-5), (2, 1e14, 3.3e20), (3, 1e15, 0.1)",
		"CREATE TABLE t (id INT PRIMARY KEY, a TEXT, b TEXT, c TEXT, v VARCHAR(30))",
		"INSERT INTO t SELECT id, x, d, x * 1, x FROM f")
	want := "1,0.0000123457,0.000012345678,1.2345678442216013e-5,0.000012345678442216013 " +
		"2,1e14,3.3e20,100000000376832,100000000376832 " +
		"3,1e15,0.1,999999986991104,999999986991104"
	if got := queryRowsText(t, db, ctx, "SELECT * FROM t ORDER BY id"); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
	// A whole DOUBLE is my_gcvt text in CHAR/VARCHAR(n) too; one that
	// does not fit is 1406, or my_gcvt's first n characters with 1265
	// under IGNORE.
	execAll(t, db, ctx,
		"CREATE TABLE s (id INT PRIMARY KEY, f DOUBLE)",
		"INSERT INTO s VALUES (1, -1000), (2, 123456.789)",
		"CREATE TABLE w (id INT PRIMARY KEY, c CHAR(4), v VARCHAR(3))")
	if _, err := db.Exec(ctx, "INSERT INTO w SELECT id, f, f FROM s"); err == nil || !strings.Contains(err.Error(), "too long") {
		t.Errorf("INSERT: %v, want 1406", err)
	}
	execAll(t, db, ctx, "INSERT IGNORE INTO w SELECT id, f, f FROM s")
	if got := queryRowsText(t, db, ctx, "SELECT * FROM w ORDER BY id"); got != "1,-1e3,-1e 2,1e5,1e5" {
		t.Errorf("got %s", got)
	}
}

// A DECIMAL value written to a BIT column is rounded half away from zero,
// and a negative one is out of range (1264; 0 outside strict mode), as
// MySQL's Field_bit::store_decimal; a BIT(64) column holds unsigned
// values and truncates DOUBLEs like narrower BIT columns.
func TestDecimalIntoBitColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE f (id INT PRIMARY KEY, dc DECIMAL(6,2))",
		"INSERT INTO f VALUES (1, -3.5), (2, 2.5)",
		"CREATE TABLE b (id INT PRIMARY KEY, b BIT(8), c BIT(64))")
	for _, q := range []string{
		"INSERT INTO b VALUES (1, -2.5, 0)",
		"INSERT INTO b SELECT id, dc, 0 FROM f",
	} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "out of range") {
			t.Errorf("%s: %v, want out of range", q, err)
		}
	}
	execAll(t, db, ctx,
		"INSERT INTO b VALUES (1, 2.5, -1), (2, -0.0, -3.5e0)",
		"SET sql_mode = ''",
		"INSERT INTO b SELECT id + 10, dc, dc FROM f",
		"INSERT INTO b VALUES (21, -0.4, -7.25)")
	want := "1,3,18446744073709551615 2,0,18446744073709551613 11,0,0 12,3,3 21,0,0"
	if got := queryRowsText(t, db, ctx, "SELECT id, b + 0, c + 0 FROM b ORDER BY id"); got != want {
		t.Errorf("got  %s\nwant %s", got, want)
	}
}
