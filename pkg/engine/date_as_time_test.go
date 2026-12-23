package engine

import "testing"

// TIME functions read a DATE value as midnight and date text by its
// leading number, as MySQL's get_time does: TIME(d) of a DATE column is
// 00:00:00 while MINUTE('2024-02-29') is 20 (00:20:24).
func TestTimeFunctionsReadDatesAsMySQL(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE td (d DATE, s VARCHAR(20))",
		"INSERT INTO td VALUES ('2024-02-29', '2024-02-29')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT TIME(d), MINUTE(d), TIME_TO_SEC(d), TIME_FORMAT(d, '%H:%i') FROM td":            "00:00:00,0,0,00:00",
		"SELECT MINUTE(s), SECOND(s), TIME_TO_SEC(s) FROM td":                                   "20,24,1224",
		"SELECT TIME('1111111111111111111'), TIME_TO_SEC(BIN(-1)), TIME('99999999999999999')":   "11:11:11,40271,<nil>",
		"SELECT MINUTE('2024-02-29'), SECOND('2024-02-29'), TIME(CURDATE())":                    "20,24,00:00:00",
		"SELECT HOUR(CAST('2024-01-01' AS DATE)), TIME(DATE_ADD('2024-01-01', INTERVAL 1 DAY))": "0,00:00:00",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}

// INSERT() checks its position against the string's bytes, then counts
// characters, as MySQL's Item_func_insert does.
func TestInsertFunctionPositionPastLastCharacter(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	q := "SELECT INSERT('a', 2, 0, 'x'), INSERT('💡', 2, 0, '12'), INSERT('éa', 3, 0, 'x'), INSERT('éa', 4, 0, 'x')"
	if got, want := queryRowsText(t, db, ctx, q), "a,💡12,éax,éa"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
