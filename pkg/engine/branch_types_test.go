package engine

import "testing"

// NULLIF is read as its integer by date and time functions, CAST reads a
// chosen hex branch as its number, and IFs typed as strings by their
// branches are DOUBLE in arithmetic, as in MySQL 8.4.
func TestNullifDatesAndStringTypedBranches(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, c := range []struct{ q, want string }{
		{"SELECT CAST(NULLIF('2024-02-29', 'a') AS DATE), CAST(NULLIF('20240229', 'a') AS DATE), YEAR(NULLIF('2024-02-29', 'a'))", "<nil>,2024-02-29,<nil>"},
		{"SELECT TIME(NULLIF('10:30:00', 'a')), CAST(NULLIF('123.5', 'a') AS TIME), CAST(IF(1, NULLIF('2024-02-29', 1), -0.75) AS DATE)", "00:00:10,00:01:23,<nil>"},
		{"SELECT NULLIF('2024-02-29', 'a'), CAST(NULLIF(DATE('2024-02-29'), '1999-01-01') AS DATE)", "2024-02-29,2024-02-29"},
		{"SELECT IFNULL(LOG(0, POW(-35, -0.75)), 'n'), IFNULL(LOG('', POW(-35, 0.5)), 'n')", "n,n"},
		{"SELECT TIME(UNIX_TIMESTAMP('abc')), CONCAT(UNIX_TIMESTAMP('1')), JSON_ARRAY(UNIX_TIMESTAMP('abc'))", "00:00:00.000000,0.000000,[0]"},
		{"SELECT TIME_TO_SEC(NULLIF('Ab', NULL)), TIME_TO_SEC(NULLIF('10:30:00', 'x'))", "0,10"},
		{"SELECT ROUND(1.23456, IF(0, 'x', 2.5)), TRUNCATE(1.23456, IF(NULL, 1, 3))", "1.235,1.234"},
		{"SELECT HEX(CHAR(IF(NULL, '', 2.5))), LEFT('abcdef', IF(0, 'x', 2.5)), ELT(IF(0, 'x', 1.5), 'a', 'b')", "03,abc,b"},
		{"SELECT SUBDATE(NULLIF('2024-02-29', 0x41), 0), DATE_ADD(NULLIF('2024-02-29', 'x'), INTERVAL 1 DAY), NULLIF('2024-02-29', 'x') + INTERVAL 1 DAY, DATE_SUB(NULLIF(20240229, 1), INTERVAL 1 DAY)", "<nil>,<nil>,<nil>,2024-02-28"},
		{"SELECT CAST(IF(1, 0x41, 'x') AS DOUBLE), CAST(CASE WHEN 1 THEN 0x41 END AS DECIMAL(10,2)), CAST(IF(1, 0x41, 'x') AS UNSIGNED)", "65,65,0"},
		{"SELECT IF(1, 2, 0x41) * 1.5, ROUND(IF(1, 2.5, 0x41)), IF(1, 1, NOW()) / 9223372036854775807", "3,2,1.0842021724855044e-19"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s: got %q, want %q", c.q, got, c.want)
		}
	}
}
