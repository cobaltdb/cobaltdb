package integration

import (
	"strings"
	"testing"
)

// Values written to columns of another type are converted as MySQL 8.4
// converts them (found by a write differential over 29 types x 50 values):
// numbers into BINARY/VARBINARY are their text (they were stored as
// numbers, with no size check), numbers past BIGINT and TRUE into
// temporal columns are date numbers (they were stored as given), a
// DECIMAL past BIGINT into VARCHAR(4) is too long, hex into BOOLEAN is a
// number, ENUM members are stored as declared ('A' into ENUM('a') is 'a')
// and fractional numbers name members by their integer part.
func TestColumnWriteConversions(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE cw (id INT PRIMARY KEY, b BINARY(3), vb VARBINARY(4), e ENUM('a','b'), s SET('x','y'), bo BOOLEAN)")
	mustExec(t, db, ctx, "INSERT INTO cw VALUES (1, 1, 12, 'A', 'Y,X', 0x41), (2, 99, 2.5, 1.9, 2.9, b'101')")
	if got := rowsToStr(t, db, ctx, "SELECT HEX(b), vb, e, s, bo FROM cw ORDER BY id"); got != "310000|12|a|x,y|65;393900|2.5|a|y|5" {
		t.Fatalf("got %q", got)
	}
	for _, c := range []struct{ table, value, want string }{
		{"VARBINARY(4)", "20240229", "too long"},
		{"BINARY(3)", "1999", "too long"},
		{"VARCHAR(4)", "-9223372036854775809", "too long"},
		{"DATE", "18446744073709551615", "Incorrect date value"},
		{"DATE", "TRUE", "Incorrect date value"},
		{"DATETIME", "9223372036854775808", "Incorrect datetime value"},
		{"TIME", "18446744073709551615", "incorrect time value"},
		{"SET('x','y')", "-9223372036854775809", "Data truncated"},
		{"TINYINT", "'2024-02-29'", "Out of range value"},
		{"INT UNSIGNED", "'-10:30'", "Out of range value"},
	} {
		mustExec(t, db, ctx, "DROP TABLE IF EXISTS w")
		mustExec(t, db, ctx, "CREATE TABLE w (c "+c.table+")")
		_, err := db.Exec(ctx, "INSERT INTO w VALUES ("+c.value+")")
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(c.want)) {
			t.Fatalf("%s <- %s: got %v, want %q", c.table, c.value, err, c.want)
		}
	}
}
