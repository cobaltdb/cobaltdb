package integration

import "testing"

// ORDER BY <indexed text column> DESC LIMIT n walks the index backwards;
// tied values (equal under the collation) come out in descending key
// order, as MySQL's backward index scan returns them. The walk's
// candidates were reversed a second time, so ties came out ascending.
func TestOrderedIndexWalkTiesFollowIndexOrder(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE tw (id INT PRIMARY KEY, b VARCHAR(10) COLLATE utf8mb4_0900_ai_ci, KEY kb (b))")
	mustExec(t, db, ctx, "INSERT INTO tw VALUES (1,'x'),(2,'y'),(3,'X'),(4,'x'),(5,NULL),(6,'w')")
	for _, c := range []struct{ sql, want string }{
		{"SELECT id FROM tw ORDER BY b DESC LIMIT 3", "2;4;3"},
		{"SELECT id FROM tw ORDER BY b DESC LIMIT 5", "2;4;3;1;6"},
		{"SELECT id FROM tw WHERE b IS NOT NULL ORDER BY b LIMIT 3", "6;1;3"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Fatalf("%s: got %q, want %q", c.sql, got, c.want)
		}
	}
}
