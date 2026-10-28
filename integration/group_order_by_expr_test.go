package integration

import "testing"

// TestGroupByOrderByExpression: in a grouped query, an ORDER BY item that is
// not a result column, a bare aggregate or a column name (ORDER BY -dept,
// ORDER BY SUM(sal) * -1, ORDER BY 1 on an expression column, a JOIN
// grouping column that is not selected) was silently ignored, so the groups
// came back in arbitrary order.
func TestGroupByOrderByExpression(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()

	mustExec(t, db, ctx, `CREATE TABLE e (id INT PRIMARY KEY, dept INT, sal INT, nm TEXT)`)
	mustExec(t, db, ctx, `INSERT INTO e VALUES (1, 1, 100, 'q'), (2, 1, 80, 'q'), (3, 2, 90, 'p'), (4, 2, 95, 'q'), (5, 3, 70, 'p'), (6, 3, 60, 'p')`)
	mustExec(t, db, ctx, `CREATE TABLE d (id INT PRIMARY KEY, nm TEXT, pos INT)`)
	mustExec(t, db, ctx, `INSERT INTO d VALUES (1, 'c', 3), (2, 'a', 1), (3, 'b', 2)`)

	for _, tc := range []struct{ sql, want string }{
		{`SELECT dept, COUNT(*) FROM e GROUP BY dept ORDER BY -dept`, "3|2;2|2;1|2"},
		{`SELECT dept, SUM(sal) FROM e GROUP BY dept ORDER BY SUM(sal) * -1`, "2|185;1|180;3|130"},
		{`SELECT dept, SUM(sal) FROM e GROUP BY dept ORDER BY MAX(sal) - MIN(sal)`, "2|185;3|130;1|180"},
		{`SELECT dept * 2, COUNT(*) FROM e GROUP BY dept * 2 ORDER BY dept * 2 DESC`, "6|2;4|2;2|2"},
		{`SELECT dept * 2, COUNT(*) FROM e GROUP BY dept * 2 ORDER BY 1 DESC`, "6|2;4|2;2|2"},
		{`SELECT SUM(sal) FROM e GROUP BY dept ORDER BY dept DESC`, "130;185;180"},
		{`SELECT dept FROM e GROUP BY dept ORDER BY CASE WHEN dept = 2 THEN 0 ELSE 1 END, dept`, "2;1;3"},
		{`SELECT dept, SUM(sal) FROM e GROUP BY dept ORDER BY -dept LIMIT 2 OFFSET 1`, "2|185;1|180"},
		{`SELECT d.nm, SUM(e.sal) FROM e JOIN d ON e.dept = d.id GROUP BY d.nm ORDER BY -SUM(e.sal)`, "a|185;c|180;b|130"},
		{`SELECT d.nm, SUM(e.sal) FROM e JOIN d ON e.dept = d.id GROUP BY d.nm, d.pos ORDER BY d.pos * -1`, "c|180;b|130;a|185"},
		// Same-named grouping columns of two tables: ORDER BY 1 / t.col
		// sorted by the other table's column.
		{`SELECT e.nm, d.nm, COUNT(*) FROM e JOIN d ON e.dept = d.id GROUP BY e.nm, d.nm ORDER BY 1, 2`, "p|a|1;p|b|2;q|a|1;q|c|2"},
		{`SELECT e.nm, d.nm, COUNT(*) FROM e JOIN d ON e.dept = d.id GROUP BY e.nm, d.nm ORDER BY e.nm DESC, d.nm`, "q|a|1;q|c|2;p|a|1;p|b|2"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s = %q, want %q", tc.sql, got, tc.want)
		}
	}
}
