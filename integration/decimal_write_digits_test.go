package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// DECIMAL writes computed from wide-scale values (found by a DECIMAL
// write fuzzer against MySQL 8.4): a quotient of a Decimal kept its
// shown scale rounded instead of do_div_mod's digits, a float operand
// of a quotient was printed at its scale with its binary noise
// (-75217488.8 / 1.0725 was off from the eighth decimal), and a
// non-strict write of an out-of-range value into DECIMAL(18,9) stored
// the float 1e9 instead of 999999999.999999999. Expected values are
// MySQL 8.4's.
func TestDecimalWriteDigits(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	for _, q := range []string{
		"CREATE TABLE src (id INT PRIMARY KEY, a DECIMAL(32,12), f DECIMAL(24,4), m DECIMAL(15,2))",
		"INSERT INTO src VALUES (1, 123456.789012345678, 98765.4321, -3574.1), (2, -0.000123456789, 12345678.9, 1), (3, 99999.999999999999, 1.0001, 1)",
		"CREATE TABLE dst (id INT PRIMARY KEY AUTO_INCREMENT, v DECIMAL(32,12), x DECIMAL(65,30))",
		"INSERT INTO dst (v, x) SELECT a * f / 7, a * f / 7 FROM src ORDER BY id",
		"CREATE TABLE q (id INT PRIMARY KEY, a DECIMAL(32,12), b DECIMAL(20,6), m DECIMAL(15,2))",
		"INSERT INTO q VALUES (4, -75217488.8, 0, -3574.1)",
		"UPDATE q SET b = (a / 1.0725) * m",
		"CREATE TABLE dl (id INT PRIMARY KEY, e DECIMAL(18,9), b DECIMAL(20,6), c DECIMAL(10,2), z DECIMAL(5,5))",
		"INSERT IGNORE INTO dl VALUES (1, 1e12, -1e20, 1e9, 3), (2, -1e12, 1e20, -1e9, -3)",
		"UPDATE IGNORE dl SET e = e * 1000, b = b - 1",
	} {
		mustExec(t, db, ctx, q)
	}
	for q, want := range map[string]string{
		"SELECT CAST(v AS CHAR), CAST(x AS CHAR) FROM dst ORDER BY id": "1741894730.354693303177|1741894730.354693303176780542857142857000;" +
			"-217.736839288436|-217.736839288436014285714285714000;14287.142857142857|14287.142857142856999985714285714000",
		"SELECT CAST(a / 1.0725 AS CHAR), CAST(b AS CHAR) FROM q": "-70132856.6899766899766900|250661843095.645688",
		"SELECT CAST(e AS CHAR), CAST(b AS CHAR), CAST(c AS CHAR), CAST(z AS CHAR) FROM dl ORDER BY id": "999999999.999999999|-99999999999999.999999|99999999.99|0.99999;" +
			"-999999999.999999999|99999999999998.999999|-99999999.99|-0.99999",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}
