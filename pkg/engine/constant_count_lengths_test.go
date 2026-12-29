package engine

import (
	"testing"
)

// String functions with a constant count are sized by the count as MySQL
// 8.4 reads it (SPACE(2.5) and SPACE('3x') are VARCHAR(3), SPACE(-1) and
// LEFT(s, -1) VARCHAR(0), REPEAT('ab', '2') VARCHAR(4)); they were
// LONGTEXT. LEFT/RIGHT with a column count keep the string's length.
func TestConstantCountStringLengths(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"SET sql_mode = ''",
		"CREATE TABLE cc0 (s VARCHAR(5) NOT NULL, n INT NOT NULL)",
		"CREATE TABLE cc AS SELECT SPACE(-1) a, SPACE(2.5) b, SPACE('3x') c, LPAD('a', -1, 'b') d, "+
			"LEFT('abcd', -1) e, REPEAT('ab', '2') f, SPACE(1e0) g, SPACE(0x03) h, RIGHT(s, n) i FROM cc0")
	got := queryRowsText(t, db, ctx, "SELECT COLUMN_TYPE FROM information_schema.COLUMNS WHERE TABLE_NAME = 'cc' ORDER BY ORDINAL_POSITION")
	if want := "varchar(0) varchar(3) varchar(3) longtext varchar(0) varchar(4) varchar(1) varchar(3) varchar(5)"; got != want {
		t.Errorf("CTAS types\n got  %s\n want %s", got, want)
	}
}
