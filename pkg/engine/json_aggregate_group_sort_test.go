package engine

import "testing"

// A GROUP BY with JSON_ARRAYAGG is grouped by MySQL 8.4's sort even when
// an index leads with the GROUP BY columns: the sort reads the index when
// it covers the statement, else the table, and leaves ties as its
// std::sort does (24 rows, past insertion sort's 16).
func TestJSONAggregateGroupsAreSorted(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	rows := "(1,3),(2,NULL),(3,NULL),(4,NULL),(5,3),(6,NULL),(7,3),(8,2),(9,2),(10,1),(11,3),(12,3),(13,1),(14,2),(15,3),(16,1)," +
		"(17,3),(18,NULL),(19,2),(20,NULL),(21,2),(22,1),(23,NULL),(24,3)"
	for _, s := range []string{
		"CREATE TABLE jg (id INT PRIMARY KEY, g INT, s VARCHAR(5), KEY kg (g))",
		"INSERT INTO jg (id, g) VALUES " + rows,
		"UPDATE jg SET s = 'x'",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT g, JSON_ARRAYAGG(id) FROM jg GROUP BY g ORDER BY g",
			"<nil>,[3, 4, 6, 18, 20, 23, 2] 1,[10, 13, 16, 22] 2,[9, 21, 19, 14, 8] 3,[1, 5, 7, 11, 12, 15, 17, 24]"},
		{"SELECT g, JSON_LENGTH(JSON_ARRAYAGG(s)), GROUP_CONCAT(id) FROM jg GROUP BY g ORDER BY g",
			"<nil>,7,2,3,4,23,6,20,18 1,4,13,22,16,10 2,5,14,9,19,8,21 3,8,11,12,1,15,17,7,5,24"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.q, got, c.want)
		}
	}
}
