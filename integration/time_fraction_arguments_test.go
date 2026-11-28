package integration

import (
	"context"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TIME, TIMEDIFF and MAKETIME show as many fractional digits as their
// number arguments have decimals (a DECIMAL its scale, a DOUBLE six, a
// string second six), and a string in number form keeps its digits; the
// results showed a float's shortest text (00:00:03.5) and MAKETIME
// truncated past microseconds. CAST AS DOUBLE is a DOUBLE (ROUND half to
// even). Time strings read up to junk warn 1292, the error of a strict
// data change. Values are MySQL 8.4's.
func TestTimeFractionArguments(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	sess := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, sess, "CREATE TABLE fdt (f DOUBLE, r FLOAT, d DECIMAL(6,2))")
	mustExec(t, db, sess, "INSERT INTO fdt VALUES (3.5, 3.5, 3.5)")
	for sql, want := range map[string]string{
		"SELECT TIME(f), TIME(r), TIME(d), TIMEDIFF(f, 1), MAKETIME(0, 0, f), MAKETIME(0, 0, d) FROM fdt": "00:00:03.500000|00:00:03.500000|00:00:03.50|00:00:02.500000|00:00:03.500000|00:00:03.50",
		"SELECT MAKETIME(1, 2, 3.50), TIME(1.50), TIMEDIFF(1.50, 0), MAKETIME(1, 2, 3.5e0)":               "01:02:03.50|00:00:01.50|00:00:01.50|01:02:03.500000",
		"SELECT TIME(-2.5e0), TIMEDIFF('10:00:00', 1.25e0), MAKETIME(1, 2, 0.1234567e0)":                  "-00:00:02.500000|09:59:58.750000|01:02:00.123457",
		"SELECT TIME(1.1234567), TIMEDIFF(1.5, 1e0), TIME(CAST(1.5 AS DOUBLE)), MAKETIME(1, 2, 3)":        "00:00:01.123457|00:00:00.500000|00:00:01.500000|01:02:03",
		"SELECT MAKETIME(1, 2, '3'), TIME('1.50'), TIMEDIFF('1.5', '0.25'), TIME('10:00:00.50')":          "01:02:03.000000|00:00:01.50|00:00:01.25|10:00:00.50",
		"SELECT ROUND(CAST(2.5 AS DOUBLE)), CAST(0.1 AS DOUBLE) + CAST(0.2 AS DOUBLE)":                    "2|0.30000000000000004",
	} {
		if got := rowsToStr(t, db, sess, sql); got != want {
			t.Errorf("%s = %s, want %s", sql, got, want)
		}
	}
	for sql, want := range map[string]string{
		"SELECT HOUR('10:30x'), TIMEDIFF('10:30:00', '12x')": "Warning|1292|Truncated incorrect time value: '10:30x';Warning|1292|Truncated incorrect time value: '12x'",
		"SELECT MAKETIME(1, 2, '3.5x')":                      "Warning|1292|Truncated incorrect DECIMAL value: '3.5x'",
		"SELECT HOUR('10:30'), TIME(' 10:30 ')":              "",
	} {
		rowsToStr(t, db, sess, sql)
		if got := rowsToStr(t, db, sess, "SHOW WARNINGS"); got != want {
			t.Errorf("%s warned %q, want %q", sql, got, want)
		}
	}
	mustExec(t, db, sess, "CREATE TABLE tw (t TIME)")
	if _, err := db.Exec(sess, "INSERT INTO tw VALUES (TIME('10:30x'))"); err == nil || err.Error() != "Truncated incorrect time value: '10:30x'" {
		t.Errorf("strict INSERT of TIME('10:30x'): %v", err)
	}
}
