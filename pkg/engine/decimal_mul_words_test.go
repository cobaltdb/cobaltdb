package engine

import "testing"

// MySQL's decimal_mul has room for nine nine-digit words: when the
// operands' integer words (from their digits) and fraction words (from
// their declared scales) need more, it drops whole low fraction words
// from the operands (half of the excess from the one with fewer fraction
// words), so their digits never reach the product. Results are MySQL
// 8.4's, which the protocol sends rounded to 30 decimals (the engine
// keeps a product's 36).
func TestDecimalProductDropsFractionWords(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE dm (id INT PRIMARY KEY, d DECIMAL(65,30))",
		"INSERT INTO dm VALUES (1, -21950088928269707956173668017116568.00438562894488991370243572783), (2, 12345678901234567890123456789012345.5), (3, 5.123456789123456789123456789123)")
	for q, want := range map[string]string{
		// d - -2.25 has 35 integer digits and 30 decimals (four words):
		// its fourth fraction word is dropped (the exact product rounds
		// to ...774979; MySQL prints ...773388).
		"SELECT (-2.25 + 0.333333333333) * (d - -2.25) FROM dm WHERE id = 1": "42071003779190923612308953602125475.585244827666290463139316773387900811",
		// The column's declared 30 decimals count, not the value's one:
		// the literal's 1e-18 is dropped.
		"SELECT d * 1234567890.000000000000000001 - d * 1234567890 FROM dm WHERE id = 2": "0.000000000000000000000000000000000000",
		// A literal's own digits: nothing is dropped.
		"SELECT 12345678901234567890123456789012345.5 * 1234567890.000000000000000001 - d * 1234567890 FROM dm WHERE id = 2": "12345678901234567.890123456789012345500000000000",
		// An integer expression next to a DECIMAL is an integer: the
		// remainder is exact, not fmod of doubles (0.000000004059).
		"SELECT ROUND(100 * 100, 2) % 0.000000004356, (100 * 100) % 0.000000004356, -(100 * 100) % 0.000000004356 FROM dm WHERE id = 1": "4.06e-09,4.06e-09,-4.06e-09",
		// Few integer digits: everything fits.
		"SELECT d * 1.000000000000000001 FROM dm WHERE id = 3": "5.123456789123456794246913578246456789",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
}
