package engine

import (
	"context"
	"strings"
	"testing"
)

// A DOUBLE read as an integer past BIGINT follows MySQL 8.4: a computed
// one fails with 1690 (CAST, integer parameters, CHAR, INTERVAL amounts),
// a DOUBLE column saturates with 1292, and a FLOAT column, a scalar
// subquery and an ungrouped constant MIN/MAX convert to BIGINT's least
// value. Interval arithmetic past a date's range is NULL with 1441
// instead of overflowing a time.Duration.
func TestDoubleBigintOverflowMatchesMySQL(t *testing.T) {
	db, err := Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	sess := NewSession()
	sess.SetSequentialUpdateSet(true) // a MySQL protocol session
	ctx := WithSession(context.Background(), sess)
	execAll(t, db, ctx,
		"CREATE TABLE dbl (f DOUBLE, r FLOAT, i INT, b BIGINT)",
		"INSERT INTO dbl VALUES (1e20, 1e20, 1, -9223372036854775808)")
	for q, want := range map[string]string{
		"SELECT CAST(POW(10, 20) AS SIGNED)":                              "'pow(10,20)'",
		"SELECT CAST(-POW(10, 20) AS UNSIGNED)":                           "'-(pow(10,20))'",
		"SELECT CAST(-1e20 AS UNSIGNED)":                                  "'-(1e20)'",
		"SELECT CAST(ROUND(1e20) AS SIGNED)":                              "'round(1e20,0)'",
		"SELECT CAST(-(-1e20) AS SIGNED)":                                 "'-(-(1e20))'",
		"SELECT CAST(f + 0 AS SIGNED) FROM dbl":                           "'(`cobaltdb`.`dbl`.`f` + 0)'",
		"SELECT CAST(AVG(f) AS SIGNED) FROM dbl":                          "'avg(`cobaltdb`.`dbl`.`f`)'",
		"SELECT LEFT('abc', POW(10, 20))":                                 "'pow(10,20)'",
		"SELECT REPEAT(NULL, POW(10, 20))":                                "'pow(10,20)'",
		"SELECT CHAR(POW(10, 20))":                                        "'pow(10,20)'",
		"SELECT DATE_ADD('2024-01-01', INTERVAL POW(10, 20) DAY)":         "'pow(10,20)'",
		"SELECT -(b) FROM dbl":                                            "'-(`cobaltdb`.`dbl`.`b`)'",
		"SELECT CAST(POW(18446744073709551615, '12x') AS SIGNED)":         "'pow(18446744073709551615,'12x')'",
		"SELECT DATE_ADD('2024-01-01', INTERVAL POW(10, 20) MICROSECOND)": "'pow(10,20)'",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "BIGINT value is out of range in "+want) {
			t.Errorf("%s: %v, want 1690 naming %s", q, err, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT EXP(1e3)":                  "'exp(1e3)'",
		"SELECT EXP(18446744073709551615)": "'exp(18446744073709551615)'",
		"SELECT COT(0)":                    "'cot(0)'",
		"SELECT COT(-0e0)":                 "'cot(-(0e0))'",
		"SELECT POW('2024-02-29 13:45:10.5', 18446744073709551615)": "'pow('2024-02-29 13:45:10.5',18446744073709551615)'",
	} {
		_, err := db.Query(ctx, q)
		if err == nil || !strings.Contains(err.Error(), "DOUBLE value is out of range in "+want) {
			t.Errorf("%s: %v, want 1690 naming %s", q, err, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT CAST(1e20 AS SIGNED), CAST(1e20 AS UNSIGNED)":                             "9223372036854775807,9223372036854775807",
		"SELECT CAST(r AS SIGNED), CAST(r AS UNSIGNED), r | 0, LEFT('abc', r) FROM dbl":   "-9223372036854775808,9223372036854775808,9223372036854775808,",
		"SELECT CAST(MAX(r) AS SIGNED) FROM dbl":                                          "-9223372036854775808",
		"SELECT CAST((SELECT f FROM dbl) AS SIGNED)":                                      "-9223372036854775808",
		"SELECT i, CAST(MAX(f) AS SIGNED), CAST(MIN(r) AS SIGNED) FROM dbl GROUP BY i":    "1,9223372036854775807,-9223372036854775808",
		"SELECT -(-9223372036854775807 - 1)":                                              "9223372036854775808",
		"SELECT DATE_ADD('2024-01-01', INTERVAL 10000000000 SECOND)":                      "2340-11-20 17:46:40",
		"SELECT DATE_ADD('2024-01-01', INTERVAL 300000000000000 MICROSECOND)":             "2033-07-04 05:20:00",
		"SELECT DATE_ADD('2024-01-01 00:00:00', INTERVAL 9000000000 MINUTE)":              "<nil>",
		"SELECT DATE_ADD('2024-01-01', INTERVAL 1e20 DAY), '9999-12-31' + INTERVAL 1 DAY": "<nil>,<nil>",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT CAST(f AS SIGNED) FROM dbl"), "9223372036854775807"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "Truncated incorrect INTEGER value: '1e20'") {
		t.Errorf("CAST of a DOUBLE column: warnings %q, want 1292", got)
	}
	queryRowsText(t, db, ctx, "SELECT DATE_ADD('9999-12-31', INTERVAL 1 DAY)")
	if got := queryRowsText(t, db, ctx, "SHOW WARNINGS"); !strings.Contains(got, "Datetime function: datetime field overflow") {
		t.Errorf("DATE_ADD past 9999: warnings %q, want 1441", got)
	}
}
