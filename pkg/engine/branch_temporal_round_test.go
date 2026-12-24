package engine

import "testing"

// IF and CASE read the chosen temporal branch's own number in number
// contexts, while IFNULL/COALESCE with a number branch are strings, as in
// MySQL; ROUND/TRUNCATE text keeps no more digits than the argument has.
func TestBranchTemporalNumbersAndRoundText(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	for _, s := range []string{
		"CREATE TABLE tt (t TIME, s VARCHAR(10))",
		"INSERT INTO tt VALUES ('10:00:00', '10:00:00')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for q, want := range map[string]string{
		"SELECT IF(1, t, 2) * 2, IFNULL(t, NULL) + 0, IFNULL(t, 2) + 0, COALESCE(t, 2) * 2, IF(1, s, t) + 0 FROM tt": "200000,100000,10,20,10",
		"SELECT ABS(CASE WHEN 1 THEN TIME('10:00:00') ELSE 0.5 END)":                                                 "100000",
		"SELECT QUOTE(IFNULL(FALSE, 3.14159)), CONCAT(COALESCE(TRUE, 1.5))":                                          "'0.00000',1.0",
		"SELECT ADDTIME('2024-02-29 13:45:10.5', -0.75)":                                                             "2024-02-29 13:45:09.750000",
		"SELECT CAST(ROUND(2.5, 2) AS CHAR), CONCAT(TRUNCATE(2.5, 3)), CONCAT(ROUND(2.555, 2))":                      "2.5,2.5,2.56",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: got %q, want %q", q, got, want)
		}
	}
}
