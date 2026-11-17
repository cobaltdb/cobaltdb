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

// TestViewColumnScale pins MySQL's text of DECIMAL columns read through
// views (plain, SELECT *, a column list with aggregates, a view of a
// view): 10.00, where the view's columns had no declared type and printed
// 10; and of arithmetic over scalar subqueries ((SELECT SUM(x)) + 1 kept
// no scale either).
func TestViewColumnScale(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	for _, s := range []string{
		"CREATE TABLE o (id INT PRIMARY KEY, cust VARCHAR(10), total DECIMAL(8,2))",
		"INSERT INTO o VALUES (1, 'a', 10), (2, 'a', 5.5)",
		"CREATE VIEW paid AS SELECT id, total FROM o",
		"CREATE VIEW allo AS SELECT * FROM o",
		"CREATE VIEW per_cust (customer, s) AS SELECT cust, SUM(total) FROM o GROUP BY cust",
		"CREATE VIEW v2 AS SELECT total FROM paid",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	for q, want := range map[string][]string{
		"SELECT total FROM paid WHERE id = 1":   {"10.00"},
		"SELECT total FROM allo WHERE id = 1":   {"10.00"},
		"SELECT s FROM per_cust":                {"15.50"},
		"SELECT total FROM v2 ORDER BY total":   {"5.50"},
		"SELECT p.total FROM paid p WHERE id=2": {"5.50"},
		// Scalar subqueries in arithmetic carry their column's scale.
		"SELECT (SELECT COUNT(*) FROM o) + (SELECT SUM(total) FROM o)":                                        {"17.50"},
		"SELECT SUM(total) / (SELECT SUM(total) FROM o) * 100 FROM o":                                         {"100.000000"},
		"WITH m AS (SELECT cust, SUM(total) d FROM o GROUP BY cust) SELECT d / (SELECT SUM(d) FROM m) FROM m": {"1.000000"},
		// SELECT * branches of a derived set operation.
		"SELECT total FROM (SELECT * FROM o UNION ALL SELECT * FROM o) x ORDER BY total LIMIT 1": {"5.50"},
	} {
		rows, err := edb.Query(t.Context(), q)
		if err != nil {
			t.Fatal(err)
		}
		defs := client.buildColumnDefinitionsForRows(rows.Columns(), rows)
		text := textFloatScales(decimalScales(defs), defs)
		if !rows.Next() {
			t.Fatalf("%s: no row", q)
		}
		row := make([]interface{}, 1)
		if err := rows.Scan(&row[0]); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		formatDecimals(row, text)
		if got := valueToWireString(row[0]); got != want[0] {
			t.Errorf("%s: %q, want %q", q, got, want[0])
		}
	}
}

// TestPreparedResultTypes pins MySQL's result metadata for prepared
// statements: a DECIMAL times an integer parameter keeps the DECIMAL scale
// (25.00, was the double 25), LENGTH is an integer (it was a DOUBLE), and a
// DOUBLE column whose values are all NULL is still DOUBLE (it was VARCHAR).
func TestPreparedResultTypes(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	for _, s := range []string{
		"CREATE TABLE p (id INT PRIMARY KEY, amt DECIMAL(10,2), d DOUBLE, bl BLOB, big BIGINT)",
		"INSERT INTO p VALUES (1, 12.5, NULL, X'00FF10', NULL)",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := edb.Query(t.Context(), "SELECT amt * ?, LENGTH(bl), d, big FROM p WHERE id = ?", int64(2), int64(1))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := client.buildBinaryColumnDefinitions(rows.Columns(), rows.ColumnTypeHints())
	if defs[0].typ != MySQLTypeNewDecimal || defs[0].decimals != 2 {
		t.Errorf("amt * ?: type %d decimals %d, want NEWDECIMAL scale 2", defs[0].typ, defs[0].decimals)
	}
	if defs[1].typ != MySQLTypeLongLong {
		t.Errorf("LENGTH(bl): type %d, want LONGLONG", defs[1].typ)
	}
	if defs[2].typ != MySQLTypeDouble {
		t.Errorf("d (NULL): type %d, want DOUBLE", defs[2].typ)
	}
	if defs[3].typ != MySQLTypeLongLong {
		t.Errorf("big (NULL): type %d, want LONGLONG", defs[3].typ)
	}
}

// TestUnixTimestampOfFractionalColumn pins MySQL's UNIX_TIMESTAMP of a
// TIMESTAMP(3) column: a DECIMAL with 3 decimals (1704067200.500), where it
// was a double that binary results printed as 1.7040672005e+09.
func TestUnixTimestampOfFractionalColumn(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	for _, s := range []string{
		"CREATE TABLE s (id INT PRIMARY KEY, ts TIMESTAMP(3) NULL, d DATETIME)",
		"INSERT INTO s VALUES (1, '2024-01-01 00:00:00.5', '2024-01-01 00:00:00')",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := edb.Query(t.Context(), "SELECT UNIX_TIMESTAMP(ts), UNIX_TIMESTAMP(d) FROM s")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := client.buildBinaryColumnDefinitions(rows.Columns(), rows.ColumnTypeHints())
	if defs[0].typ != MySQLTypeNewDecimal || defs[0].decimals != 3 {
		t.Errorf("UNIX_TIMESTAMP(ts): type %d decimals %d, want NEWDECIMAL 3", defs[0].typ, defs[0].decimals)
	}
	if defs[1].typ == MySQLTypeDouble {
		t.Errorf("UNIX_TIMESTAMP(d): DOUBLE, want an integer type")
	}
}

// TestRoutineDecimalVariableScale pins MySQL's text of a stored program
// variable declared DECIMAL(6,3): it reads 1.500 and gives products its
// scale (price * x of a DECIMAL(8,2) price is 14.98500); it was bound as
// the plain number 1.5.
func TestRoutineDecimalVariableScale(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	client := &MySQLClient{}
	for _, s := range []string{
		"CREATE TABLE inv (id INT PRIMARY KEY, price DECIMAL(8,2))",
		"INSERT INTO inv VALUES (1, 9.99)",
		"CREATE PROCEDURE listing() BEGIN DECLARE x DECIMAL(6,3) DEFAULT 1.5; SELECT price * x, x, CONCAT('v=', x) FROM inv; END",
	} {
		if _, err := edb.Exec(t.Context(), s); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := edb.Query(t.Context(), "CALL listing()")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	defs := client.buildColumnDefinitionsForRows(rows.Columns(), rows)
	text := textFloatScales(decimalScales(defs), defs)
	if !rows.Next() {
		t.Fatal("no row")
	}
	row := make([]interface{}, 3)
	if err := rows.Scan(&row[0], &row[1], &row[2]); err != nil {
		t.Fatal(err)
	}
	formatDecimals(row, text)
	want := []string{"14.98500", "1.500", "v=1.500"}
	for i, v := range row {
		if got := valueToWireString(v); got != want[i] {
			t.Errorf("column %d: %q, want %q", i, got, want[i])
		}
	}
}
