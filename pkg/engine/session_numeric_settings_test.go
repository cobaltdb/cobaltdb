package engine

import (
	"strings"
	"testing"
)

// SET lc_time_names names the locale of DATE_FORMAT's, DAYNAME's and
// MONTHNAME's names (by name, case ignored, or by MySQL's id), while
// STR_TO_DATE keeps English; sql_mode takes MySQL's bit mask, and the
// character set and collation variables a collation id, as mysqlbinlog
// writes them. Values are MySQL 8.4's.
func TestSessionLocaleAndNumericSettings(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	check := func(q, want string) {
		t.Helper()
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s\n got %q\nwant %q", q, got, want)
		}
	}
	refused := func(q, msg string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), msg) {
			t.Errorf("%s: got %v, want %q", q, err, msg)
		}
	}
	execAll(t, db, ctx, "SET lc_time_names = 'DE_de'")
	check("SELECT @@lc_time_names, DATE_FORMAT('2024-03-01', '%W %M %a %b'), DAYNAME('2024-03-03'), MONTHNAME(1000), "+
		"DATE_FORMAT('2000-10-00', '%W'), STR_TO_DATE('1 March 2024', '%d %M %Y')",
		"de_DE,Freitag März Fr Mär,Sonntag,Oktober,Samstag,2024-03-01")
	execAll(t, db, ctx, "SET lc_time_names = 2")
	check("SELECT @@lc_time_names, DATE_FORMAT('2024-01-01', '%b|%a')", "ja_JP, 1月|月")
	refused("SET lc_time_names = 'xx'", "Unknown locale: 'xx'")
	refused("SET lc_time_names = 111", "Unknown locale: '111'")
	refused("SET lc_time_names = NULL", "can't be set to the value of 'NULL'")
	refused("SET lc_time_names = 1.0", "Incorrect argument type to variable 'lc_time_names'")
	execAll(t, db, ctx, "SET lc_time_names = DEFAULT")
	check("SELECT @@lc_time_names, DAYNAME('2024-03-03')", "en_US,Sunday")

	execAll(t, db, ctx, "SET @@session.sql_mode = 1168113696")
	check("SELECT @@sql_mode", "ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,NO_ZERO_IN_DATE,NO_ZERO_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION")
	execAll(t, db, ctx, "SET sql_mode = 262145")
	check("SELECT @@sql_mode", "REAL_AS_FLOAT,PIPES_AS_CONCAT,ANSI_QUOTES,IGNORE_SPACE,ONLY_FULL_GROUP_BY,ANSI")
	execAll(t, db, ctx, "SET sql_mode = 'not_used'")
	check("SELECT @@sql_mode", "NOT_USED")
	refused("SET sql_mode = 256", "sql_mode=0x00000100 is not supported.")
	refused("SET sql_mode = 8589934592", "can't be set to the value of '8589934592'")
	refused("SET sql_mode = '1168113696'", "can't be set to the value of '1168113696'")
	refused("SET sql_mode = 1.5", "Incorrect argument type to variable 'sql_mode'")

	execAll(t, db, ctx, "SET @@session.character_set_client = 33, @@session.collation_connection = 8")
	check("SELECT @@character_set_client, @@collation_connection", "utf8mb3,latin1_swedish_ci")
	execAll(t, db, ctx, "SET @@session.character_set_client = 255, @@session.collation_connection = 255")
	check("SELECT @@character_set_client, @@collation_connection", "utf8mb4,utf8mb4_0900_ai_ci")
	refused("SET character_set_client = 999", "Unknown character set: '999'")
	refused("SET collation_connection = 999", "Unknown collation: '999'")
}
