package engine

import (
	"strings"
	"testing"
)

// Negating a BIGINT UNSIGNED value past BIGINT follows MySQL 8.4's
// Item_func_neg: a constant is an exact DECIMAL, a column's value
// overflows BIGINT (1690) past -2^63; ~x is an integer next to a
// DECIMAL; and the 1690 of such values names the operands as written.
func TestUnsignedNegationAndBitNotArithmetic(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE un (u BIGINT UNSIGNED)",
		"INSERT INTO un VALUES (18446744073709551614), (5), (9223372036854775808)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string]string{
		"SELECT -~1, -CAST(~1 AS UNSIGNED), -~1 + 0, -9223372036854775808, -CAST(9223372036854775808 AS UNSIGNED)": "-18446744073709551614,-18446744073709551614,-18446744073709551614,-9223372036854775808,-9223372036854775808",
		"SELECT ~1 * 2.0, ~1 + 0.5, ~1 * 1.5, -~1 * 1.0":                                                           "36893488147419103228.0,18446744073709551614.5,27670116110564327421.0,-18446744073709551614.0",
		"SELECT -u FROM un WHERE u < 10 OR u = 9223372036854775808 ORDER BY u":                                     "-5 -9223372036854775808",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	// ~0 is an integer for DECIMAL scales: COALESCE(~0, 1.5) prints
	// 18446744073709551615.0.
	rows, err := db.Query(ctx, "SELECT COALESCE(~0, 1.5), IFNULL(~0, 1.5)")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(rows.ColumnTypeHints(), "|"); !strings.HasSuffix(got, ",1)") || strings.Count(got, ",1)") != 2 {
		t.Errorf("COALESCE(~0, 1.5) hints %s, want DECIMAL scale 1", got)
	}
	_ = rows.Close()
	// A hex literal is unsigned in arithmetic, a bit-value literal is not.
	rows, err = db.Query(ctx, "SELECT 0x41 - 1, 0x41 * 2, b'1' + 1")
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(rows.ColumnTypeHints(), "|"), "BIGINT UNSIGNED|BIGINT UNSIGNED|BIGINT"; got != want {
		t.Errorf("hex arithmetic hints %s, want %s", got, want)
	}
	_ = rows.Close()
	for q, want := range map[string]string{
		"SELECT -u FROM un":       "BIGINT value is out of range in '-(`cobaltdb`.`un`.`u`)'",
		"SELECT -(u + 1) FROM un": "BIGINT value is out of range in '-((`cobaltdb`.`un`.`u` + 1))'",
		"SELECT ~0 + 1":           "BIGINT UNSIGNED value is out of range in '(~(0) + 1)'",
		"SELECT 0 - ~0":           "BIGINT UNSIGNED value is out of range in '(0 - ~(0))'",
	} {
		rows, err := db.Query(ctx, q)
		if err == nil {
			for rows.Next() {
			}
			err = rows.Err()
			_ = rows.Close()
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want %s", q, err, want)
		}
	}
}

// Branches of COALESCE/IF/CASE/LEAST that are all BIGINT UNSIGNED keep
// that type when the row's value is NULL, and a mix of signed and
// unsigned integers is MySQL's DECIMAL(21,0); bit operators are NOT NULL
// over NOT NULL operands in CREATE TABLE ... SELECT.
func TestUnsignedBranchTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows, err := db.Query(ctx, "SELECT IF(1, NULL, ~0), CASE WHEN 1 THEN NULL ELSE 5 | 1 END, IF(1, -1, CAST(1 AS UNSIGNED)), LEAST(-1, ~0), IF(1, NULL, 5)")
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if want := "BIGINT UNSIGNED|BIGINT UNSIGNED|DECIMAL(21,0)|DECIMAL(21,0)|BIGINT"; got != want {
		t.Errorf("hints %s, want %s", got, want)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE ct AS SELECT ~0 a, 5 & 3 b, IF(1, -1, ~0) c"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE, IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'ct' ORDER BY ORDINAL_POSITION"), "bigint unsigned,NO bigint unsigned,NO decimal(21,0),NO"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
}

// YEAR(d) and CRC32(s) are INT UNSIGNED: MIN/MAX of them are BIGINT
// UNSIGNED, a signed branch next to CRC32 makes DECIMAL(10,0) and next
// to YEAR(d) int (bigint in IFNULL); MIN/MAX of a YEAR column are YEAR
// when grouped, as MySQL 8.4 types them in CREATE TABLE ... SELECT.
func TestYearAndCRC32ResultTypes(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE yy (dt DATE, y YEAR, s VARCHAR(5))",
		"INSERT INTO yy VALUES ('2024-02-29', 2001, 'a')",
		"CREATE TABLE cz AS SELECT MIN(YEAR(dt)) h, IFNULL(YEAR(dt), 1) i, COALESCE(YEAR(dt), -1) j, CRC32(s) + 1 k, COALESCE(CRC32(s), 1) e, MIN(MONTH(dt)) b, MAX(y) g FROM yy GROUP BY dt, s",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'cz' ORDER BY ORDINAL_POSITION")
	if want := "bigint unsigned bigint int int unsigned decimal(10,0) bigint year"; got != want {
		t.Errorf("CTAS columns %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT YEAR(dt), MAX(y) FROM yy")
	if err != nil {
		t.Fatal(err)
	}
	hints := strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if !strings.HasPrefix(hints, "BIGINT UNSIGNED|") || strings.Contains(hints, "YEAR") {
		t.Errorf("hints %s: want YEAR(dt) unsigned and an ungrouped MAX(y) no YEAR", hints)
	}
	// MIN/MAX of YEAR(d) are sent as a YEAR without ZEROFILL, and
	// arithmetic over one is unsigned: CTAS bigint unsigned, int unsigned.
	rows, err = db.Query(ctx, "SELECT MAX(YEAR(dt)), MAX(YEAR(dt)) + 0 FROM yy")
	if err != nil {
		t.Fatal(err)
	}
	hints = strings.Join(rows.ColumnTypeHints(), "|")
	_ = rows.Close()
	if hints != "YEAR UNSIGNED|BIGINT UNSIGNED" {
		t.Errorf("MAX(YEAR(dt)) hints %s", hints)
	}
	if _, err := db.Exec(ctx, "CREATE TABLE cm AS SELECT MAX(YEAR(dt)) a, MAX(YEAR(dt)) + 0 b FROM yy"); err != nil {
		t.Fatal(err)
	}
	got = queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'cm' ORDER BY ORDINAL_POSITION")
	if want := "bigint unsigned int unsigned"; got != want {
		t.Errorf("CTAS of MAX(YEAR(dt)) %q, want %q", got, want)
	}
}

// MAX(YEAR(d)) is a YEAR unless MySQL groups through a temporary table
// (a GROUP BY no index serves, an expression, a join or an ORDER BY of
// an aggregate), which makes it a LONGLONG; a sort-based aggregate or
// WITH ROLLUP keeps the YEAR.
func TestGroupedMaxYearType(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE gy (id INT PRIMARY KEY, g INT, h VARCHAR(5), d DATE, KEY kg (g))",
		"INSERT INTO gy VALUES (1, 1, 'a', '2024-01-05'), (2, 2, 'b', '1999-12-31')",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatal(q, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT MAX(YEAR(d)) FROM gy":                                                "YEAR UNSIGNED",
		"SELECT g, MAX(YEAR(d)) FROM gy GROUP BY g":                                  "YEAR UNSIGNED",
		"SELECT h, MAX(YEAR(d)) FROM gy GROUP BY h":                                  "BIGINT UNSIGNED",
		"SELECT g, MAX(YEAR(d)) FROM gy GROUP BY g ORDER BY 2":                       "BIGINT UNSIGNED",
		"SELECT h, MAX(YEAR(d)), GROUP_CONCAT(id) FROM gy GROUP BY h":                "YEAR UNSIGNED",
		"SELECT h, MAX(YEAR(d)) FROM gy GROUP BY h WITH ROLLUP":                      "YEAR UNSIGNED",
		"SELECT x.h, MAX(YEAR(y.d)) FROM gy x JOIN gy y ON x.id = y.id GROUP BY x.h": "BIGINT UNSIGNED",
	} {
		rows, err := db.Query(ctx, q)
		if err != nil {
			t.Fatal(q, err)
		}
		hints := rows.ColumnTypeHints()
		rows.Close()
		col := 1 // MAX(YEAR(...)) is the second item, but alone
		if len(hints) == 1 {
			col = 0
		}
		if got := hints[col]; got != want {
			t.Errorf("%s: hint %q, want %q", q, got, want)
		}
	}
}
