package integration

import "testing"

// A text BETWEEN bound that names no date is the zero date next to a
// DATE/DATETIME column, as in MySQL 8.4: t BETWEEN 'a' AND '2024-12-31'
// holds and t BETWEEN 0 AND 'b' does not (as strings they compared the
// other way), with or without an index on the column.
func TestBetweenNoDateTextBound(t *testing.T) {
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE tb (id INT PRIMARY KEY, t DATETIME, d DATE)")
	mustExec(t, db, ctx, "INSERT INTO tb VALUES (1, '2024-01-01 10:00:00', '2024-01-01'), (2, '2023-05-05 00:00:00', '2023-05-05')")
	check := func(stage string) {
		for _, c := range []struct{ sql, want string }{
			{"SELECT COUNT(*) FROM tb WHERE t BETWEEN 'a' AND '2024-12-31'", "2"},
			{"SELECT COUNT(*) FROM tb WHERE t BETWEEN 0 AND 'b'", "0"},
			{"SELECT COUNT(*) FROM tb WHERE d BETWEEN 'x' AND '2030-01-01'", "2"},
			{"SELECT COUNT(*) FROM tb WHERE t BETWEEN '2023-01-01' AND 'zz'", "0"},
			{"SELECT COUNT(*) FROM tb WHERE id = 1 AND t BETWEEN 'a' AND '2024-12-31'", "1"},
			{"SELECT COUNT(*) FROM tb WHERE t BETWEEN '2023-01-01' AND '2023-12-31'", "1"},
		} {
			if got := rowsToStr(t, db, ctx, c.sql); got != c.want {
				t.Errorf("%s: %s = %q, want %q", stage, c.sql, got, c.want)
			}
		}
	}
	check("no index")
	mustExec(t, db, ctx, "CREATE INDEX it ON tb (t)")
	mustExec(t, db, ctx, "CREATE INDEX id2 ON tb (d)")
	mustExec(t, db, ctx, "CREATE INDEX ic ON tb (id, t)")
	check("indexed")
}
