package engine

import "testing"

// TestJoinOrderByJoinedColumnNotSelected: an unqualified ORDER BY column
// of a joined (not the first) table that the select list lacks sorts the
// rows; it used to be skipped, returning them in join order.
func TestJoinOrderByJoinedColumnNotSelected(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx,
		"CREATE TABLE a1 (id INT, x INT)", "CREATE TABLE b1 (id INT, y INT)",
		"INSERT INTO a1 VALUES (1, 10), (2, 20), (NULL, 5)",
		"INSERT INTO b1 VALUES (1, 100), (3, 300), (NULL, 6)")
	for _, c := range []struct{ q, want string }{
		{"SELECT a1.x FROM a1 JOIN b1 ORDER BY y DESC, x", "5 10 20 5 10 20 5 10 20"},
		{"SELECT x FROM a1 RIGHT JOIN b1 USING (id) ORDER BY y DESC", "<nil> 10 <nil>"},
		{"SELECT id FROM a1 RIGHT JOIN b1 USING (id) ORDER BY y", "<nil> 1 3"},
		{"SELECT x FROM a1 NATURAL RIGHT JOIN b1 ORDER BY y DESC", "<nil> 10 <nil>"},
		{"SELECT a1.x FROM a1 JOIN b1 ORDER BY y DESC, x LIMIT 4", "5 10 20 5"},
	} {
		if got := queryRowsText(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.q, got, c.want)
		}
	}
}
