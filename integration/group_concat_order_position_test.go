package integration

import (
	"context"
	"testing"
)

// TestGroupConcatOrderByPositionAndSHA2Null pins MySQL 8.4's results:
// ORDER BY n inside GROUP_CONCAT names its n-th argument (it sorted by the
// constant n, leaving rows in table order), and SHA2(x, NULL) is NULL (the
// default length was used).
func TestGroupConcatOrderByPositionAndSHA2Null(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE gc (id INT PRIMARY KEY, grp INT, a INT, c CHAR(1))")
	mustExec(t, db, ctx, "INSERT INTO gc VALUES (1,3,4,'E'),(2,3,5,'C'),(3,3,6,'D'),(4,2,2,'b'),(5,2,3,'a')")
	cases := []struct{ q, want string }{
		{"SELECT grp, GROUP_CONCAT(c ORDER BY 1) FROM gc GROUP BY grp ORDER BY grp", "2|a,b;3|C,D,E"},
		{"SELECT GROUP_CONCAT(c ORDER BY 1 DESC SEPARATOR '|') FROM gc WHERE grp = 3", "E|D|C"},
		{"SELECT GROUP_CONCAT(a, c ORDER BY 2) FROM gc WHERE grp = 3", "5C,6D,4E"},
		{"SELECT SHA2('hello', NULL) IS NULL, SHA2(NULL, 256) IS NULL", "true|true"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
