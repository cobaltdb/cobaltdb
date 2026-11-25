package integration

import (
	"strings"
	"testing"
)

// Inside a transaction, a UNIQUE value an earlier statement freed (by
// updating or deleting its holder) may be given to another row by UPDATE,
// as in MySQL; it failed with 1062 because the check found the committed
// holder in the index tree. UPDATE IGNORE, which runs row by row, skipped
// such rows (SET a = a + 3 over 4 and 1 left the 1).
func TestUniqueValueFreedInTransaction(t *testing.T) {
	for _, c := range []struct {
		steps []string
		want  string
	}{
		{[]string{"UPDATE w1 SET a = 7 WHERE id = 5", "UPDATE w1 SET a = 4 WHERE id = 10"}, "5|7;10|4"},
		{[]string{"DELETE FROM w1 WHERE id = 5", "UPDATE w1 SET a = 4 WHERE id = 10"}, "10|4"},
		{[]string{"UPDATE w1 SET a = NULL WHERE id = 5", "UPDATE w1 SET a = 4 WHERE id = 10", "UPDATE w1 SET a = 1 WHERE id = 5"}, "5|1;10|4"},
	} {
		db, ctx := p2db(t)
		mustExec(t, db, ctx, "CREATE TABLE w1 (id INT PRIMARY KEY, a INT, UNIQUE KEY ua (a))")
		mustExec(t, db, ctx, "INSERT INTO w1 VALUES (5, 4), (10, 1)")
		mustExec(t, db, ctx, "BEGIN")
		for _, s := range c.steps {
			mustExec(t, db, ctx, s)
		}
		mustExec(t, db, ctx, "COMMIT")
		if got := rowsToStr(t, db, ctx, "SELECT * FROM w1 ORDER BY id"); got != c.want {
			t.Errorf("%v: got %q, want %q", c.steps, got, c.want)
		}
	}
	// A value another row took in the transaction stays taken.
	db, ctx := p2db(t)
	mustExec(t, db, ctx, "CREATE TABLE w1 (id INT PRIMARY KEY, a INT, UNIQUE KEY ua (a))")
	mustExec(t, db, ctx, "INSERT INTO w1 VALUES (5, 4), (10, 1)")
	mustExec(t, db, ctx, "BEGIN")
	mustExec(t, db, ctx, "UPDATE w1 SET a = 7 WHERE id = 5")
	mustExec(t, db, ctx, "UPDATE w1 SET a = 4 WHERE id = 10")
	if _, err := db.Exec(ctx, "UPDATE w1 SET a = 4 WHERE id = 5"); err == nil || !strings.Contains(err.Error(), "'4'") {
		t.Fatalf("taking a value held in the transaction: err = %v", err)
	}
	mustExec(t, db, ctx, "ROLLBACK")
	// UPDATE IGNORE runs row by row and sees the rows it changed.
	mustExec(t, db, ctx, "UPDATE IGNORE w1 SET a = a + 3")
	if got := rowsToStr(t, db, ctx, "SELECT * FROM w1 ORDER BY id"); got != "5|7;10|4" {
		t.Fatalf("UPDATE IGNORE: %q", got)
	}
}
