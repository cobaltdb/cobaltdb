package query

import "testing"

// PI() has 6 fixed decimals that + - * keep, / adds 4 to, and an
// approximate operand drops, as MySQL types them.
func TestFixedDoubleDecimals(t *testing.T) {
	for sql, want := range map[string]int{
		"SELECT PI()": 6, "SELECT PI() + 0": 6, "SELECT PI() * 1.25": 6, "SELECT PI() / 2": 10,
		"SELECT -PI()": 6, "SELECT ABS(PI())": 6, "SELECT PI() * PI()": 6, "SELECT PI() + 1.1234567": 7,
		"SELECT PI() * 2e0": -1, "SELECT SQRT(PI())": -1, "SELECT 1 + 2": -1,
	} {
		stmt, err := Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		d, ok := FixedDoubleDecimals(stmt.(*SelectStmt).Columns[0])
		if !ok {
			d = -1
		}
		if d != want {
			t.Errorf("%s: %d, want %d", sql, d, want)
		}
	}
}
