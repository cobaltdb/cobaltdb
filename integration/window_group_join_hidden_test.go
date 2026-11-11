package integration

import "testing"

// TestGroupedJoinWindowReadsUnselectedGroupColumn pins a window over the
// groups of a join that orders or partitions by a grouped column the
// SELECT list leaves out: SUM(SUM(id)) OVER (ORDER BY sex ...) ... GROUP
// BY sex accumulates in sex order (MySQL 8.4's results). The join path
// read sex as NULL there, so the window kept the groups' order.
func TestGroupedJoinWindowReadsUnselectedGroupColumn(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE w1 (id INT, sex CHAR(1))",
		"INSERT INTO w1 VALUES (1, 'M'), (2, 'F'), (3, 'F'), (4, 'F'), (5, 'M'), (10, NULL), (11, NULL)",
		"CREATE TABLE w2 (user_id INT NOT NULL)",
		"INSERT INTO w2 VALUES (1), (2), (1), (3), (4), (4), (5)",
	} {
		mustExec(t, db, ctx, s)
	}
	for _, c := range []struct{ sql, want string }{
		{"SELECT SUM(id), SUM(SUM(id)) OVER (ORDER BY sex ROWS UNBOUNDED PRECEDING) AS s FROM w1, w2 WHERE w1.id = w2.user_id GROUP BY sex ORDER BY s", "13|13;7|20"},
		{"SELECT SUM(id), ROW_NUMBER() OVER (ORDER BY sex DESC) AS r FROM w1 JOIN w2 ON w1.id = w2.user_id GROUP BY sex ORDER BY r", "7|1;13|2"},
	} {
		if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
			t.Errorf("%s = %s, want %s", c.sql, got, c.want)
		}
	}
}
