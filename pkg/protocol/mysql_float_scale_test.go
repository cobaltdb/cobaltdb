package protocol

import (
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
