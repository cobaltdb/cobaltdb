package protocol

import (
	"github.com/cobaltdb/cobaltdb/pkg/query"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// FLOAT(M,D) and DOUBLE(M,D) columns have D fixed decimals, which MySQL's
// text results write out: Dolibarr's double(24,8) prices read
// "10.50000000" in PHP, CobaltDB sent "10.5". Binary results keep the
// floating-point value. Expected texts are MySQL 8.4's.
func TestFixedDecimalDoublesInTextResults(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	for _, s := range []string{
		"CREATE TABLE pr (id INT PRIMARY KEY, price DOUBLE(24,8), tx DOUBLE(7,4), r REAL(10,2), plain DOUBLE)",
		"INSERT INTO pr VALUES (1, 10.5, 20, 3.333, 1.5), (2, -0.125, 0, 0, 0.1), (3, NULL, NULL, NULL, NULL)",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := edb.Query(t.Context(), "SELECT id, price, tx, r, plain FROM pr ORDER BY id")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := client.buildColumnDefinitionsForRows(rows.Columns(), rows)
	text := textFloatScales(decimalScales(defs), defs)
	if binary := decimalScales(defs); binary != nil {
		t.Errorf("binary results format doubles: %v", binary)
	}
	want := [][]string{
		{"1", "10.50000000", "20.0000", "3.33", "1.5"},
		{"2", "-0.12500000", "0.0000", "0.00", "0.1"},
		{"3", "<nil>", "<nil>", "<nil>", "<nil>"},
	}
	for r := 0; rows.Next(); r++ {
		row := make([]interface{}, 5)
		dest := make([]interface{}, 5)
		for i := range dest {
			dest[i] = &row[i]
		}
		if err := rows.Scan(dest...); err != nil {
			t.Fatal(err)
		}
		formatDecimals(row, text)
		for i, v := range row {
			got := "<nil>"
			if v != nil {
				got = valueToWireString(v)
			}
			if got != want[r][i] {
				t.Errorf("row %d column %d: %q, want %q", r, i, got, want[r][i])
			}
		}
	}
}

// TestFixedDecimalFloatAggregates pins MySQL's text of SUM and AVG over a
// FLOAT(M,D) column: SUM keeps D decimals (51.80), AVG has D+4 (12.950000).
// They were sent without a scale ("51.8", "12.95"); PI() has 6 decimals
// (3.141593, sent as 3.141592653589793). Expected texts are
// MySQL 8.4's.
func TestFixedDecimalFloatAggregates(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	for _, s := range []string{
		"CREATE TABLE f (num FLOAT(5,2), user CHAR(20))",
		"INSERT INTO f VALUES (10.3,'nem'),(30.13,'nem'),(5.2,'nem'),(6.17,'nem'),(30.23,'sinisa')",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := edb.Query(t.Context(), "SELECT user, SUM(num), AVG(num), MAX(num), PI() FROM f WHERE user = 'nem' GROUP BY user")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := client.buildColumnDefinitionsForRows(rows.Columns(), rows)
	text := textFloatScales(decimalScales(defs), defs)
	want := []string{"nem", "51.80", "12.950000", "30.13", "3.141593"}
	if !rows.Next() {
		t.Fatal("no row")
	}
	row := make([]interface{}, 5)
	dest := make([]interface{}, 5)
	for i := range dest {
		dest[i] = &row[i]
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	formatDecimals(row, text)
	for i, v := range row {
		if got := valueToWireString(v); got != want[i] {
			t.Errorf("column %d: %q, want %q", i, got, want[i])
		}
	}
}

// TestFormatDecimalsExact pins exact DECIMAL text: Decimals and BIGINT
// UNSIGNED values keep every digit at the column's scale, and a float whose
// value times 10^scale passes 2^53 is rounded from its decimal text (1e12
// at scale 11 printed 999999999999.99987792969).
func TestFormatDecimalsExact(t *testing.T) {
	row := []interface{}{query.Decimal("12345678901234567.89"), query.Decimal("-0.000000000000000001"), uint64(18446744073709551615), 1e12, query.Decimal("1.123456789012345678")}
	formatDecimals(row, []int{2, 18, 0, 11, 2})
	want := []interface{}{"12345678901234567.89", "-0.000000000000000001", "18446744073709551615", "1000000000000.00000000000", "1.12"}
	for i := range want {
		if row[i] != want[i] {
			t.Errorf("value %d = %#v, want %#v", i, row[i], want[i])
		}
	}
}

// TestStoredFunctionResultScale pins MySQL's text for a stored function
// RETURNS DECIMAL(10,2): its results carry the declared scale (0.50, 0.00),
// where they were written as computed (0.5, 0).
func TestStoredFunctionResultScale(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	if _, err := edb.Exec(t.Context(), "CREATE FUNCTION fee(x DECIMAL(10,2)) RETURNS DECIMAL(10,2) DETERMINISTIC BEGIN DECLARE f DECIMAL(10,2) DEFAULT 0; IF x > 100 THEN SET f = x * 0.01; ELSEIF x > 10 THEN SET f = 0.5; END IF; RETURN f; END"); err != nil {
		t.Fatal(err)
	}
	rows, err := edb.Query(t.Context(), "SELECT fee(5), fee(50), fee(1000), fee(NULL)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := client.buildColumnDefinitionsForRows(rows.Columns(), rows)
	text := textFloatScales(decimalScales(defs), defs)
	want := []string{"0.00", "0.50", "10.00", "0.00"}
	if !rows.Next() {
		t.Fatal("no row")
	}
	row := make([]interface{}, 4)
	dest := make([]interface{}, 4)
	for i := range dest {
		dest[i] = &row[i]
	}
	if err := rows.Scan(dest...); err != nil {
		t.Fatal(err)
	}
	formatDecimals(row, text)
	for i, v := range row {
		if got := valueToWireString(v); got != want[i] {
			t.Errorf("column %d: %q, want %q", i, got, want[i])
		}
	}
}
