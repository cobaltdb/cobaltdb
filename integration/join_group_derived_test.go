package integration

import "testing"

// TestParenthesizedJoinStartingWithDerivedTable pins MySQL's FROM
// ((SELECT ...) AS a JOIN t ON ...): the outer parentheses hold a join
// whose first table is a derived table. The parser took ((SELECT as a
// parenthesized query and failed at the alias.
func TestParenthesizedJoinStartingWithDerivedTable(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE ta (ID INT)",
		"CREATE TABLE tb (FID INT, v INT)",
		"INSERT INTO ta VALUES (1), (2)",
		"INSERT INTO tb VALUES (1, 10), (3, 30)",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT tb.* FROM ((SELECT * FROM ta) AS A INNER JOIN tb ON A.ID = tb.FID)", "1|10"},
		{"SELECT x.ID, tb.v FROM ((SELECT * FROM ta) x LEFT JOIN tb ON x.ID = tb.FID) ORDER BY x.ID", "1|10;2|NULL"},
		{"SELECT * FROM ta JOIN ((SELECT * FROM ta) AS A JOIN tb ON A.ID = tb.FID) ON ta.ID = A.ID", "1|1|1|10"},
		{"SELECT * FROM ((SELECT ID FROM ta) UNION (SELECT 5)) u ORDER BY ID", "1;2;5"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
