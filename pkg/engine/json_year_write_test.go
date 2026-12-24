package engine

import "testing"

// A JSON number written to a YEAR column rounds half away from zero, as
// MySQL's JSON val_int does, and a JSON string or boolean is refused.
func TestJSONIntoYearColumn(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, q := range []string{
		"CREATE TABLE jy (id INT PRIMARY KEY, y YEAR)",
		"INSERT INTO jy VALUES (1, JSON_EXTRACT('[2.5]', '$[0]'))",
		"INSERT INTO jy SELECT 2, JSON_EXTRACT('[69.5]', '$[0]')",
		"INSERT INTO jy VALUES (3, NULL)",
		"UPDATE jy SET y = JSON_EXTRACT('[1, 1999]', '$[1]') WHERE id = 3",
	} {
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	for _, q := range []string{
		`UPDATE jy SET y = JSON_EXTRACT('[1, "5"]', '$[1]') WHERE id = 3`,
		"UPDATE jy SET y = JSON_EXTRACT('[1, true]', '$[1]') WHERE id = 3",
	} {
		if _, err := db.Exec(ctx, q); err == nil {
			t.Errorf("%s: want 1366", q)
		}
	}
	if got, want := queryRowsText(t, db, ctx, "SELECT y FROM jy ORDER BY id"), "2003 1970 1999"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
