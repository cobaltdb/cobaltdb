package engine

import "testing"

// Digit text with a zero month or day is a zero date to date functions,
// DATE() of a zero date follows the session's zero-date modes, and
// unsigned-typed integer arithmetic past BIGINT is BIGINT UNSIGNED, as in
// MySQL 8.4.
func TestZeroDigitDatesAndUnsignedSums(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT MONTH('20240100'), DAY('20240100'), YEAR('1000001'), DATE_FORMAT('20240100', '%Y-%m-%d'), " +
		"QUARTER('20240100'), DATE('2024-01-00'), DATE(20240100), CONCAT(9223372036854775807 + 0x41)"
	if got, want := queryRowsText(t, db, ctx, q), "1,0,2010,2024-01-00,1,<nil>,<nil>,9223372036854775872"; got != want {
		t.Errorf("default sql_mode: got %q, want %q", got, want)
	}
	if _, err := db.Exec(ctx, "SET sql_mode = ''"); err != nil {
		t.Fatal(err)
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT DATE('2024-01-00'), DATE(20240100), DATE(0), DATE('0000-00-00')"), "2024-01-00,2024-01-00,0000-00-00,0000-00-00"; got != want {
		t.Errorf("empty sql_mode: got %q, want %q", got, want)
	}
	rows, err := db.Query(ctx, "SELECT 0x41 * 9223372036854775807")
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		rows.Close()
	}
	if err == nil {
		t.Error("0x41 * 9223372036854775807: no error")
	}
}
