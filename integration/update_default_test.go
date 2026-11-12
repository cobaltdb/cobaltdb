package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// mysqlUpdateSession is a session that assigns UPDATE SET items left to
// right, as the MySQL protocol server's sessions do.
func mysqlUpdateSession() context.Context {
	sess := engine.NewSession()
	sess.SetSequentialUpdateSet(true)
	return engine.WithSession(context.Background(), sess)
}

// TestUpdateSetDefault pins MySQL 8.4's results for DEFAULT outside
// INSERT ... VALUES: UPDATE ... SET c = DEFAULT and ON DUPLICATE KEY
// UPDATE c = DEFAULT store the column's default (an expression default
// reads the row), DEFAULT(col) is col's default, and a NOT NULL column
// without one fails with 1364. The keyword evaluated to NULL there and
// DEFAULT(col) did not parse.
func TestUpdateSetDefault(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := mysqlUpdateSession()
	mustExec(t, db, ctx, "CREATE TABLE ud (id INT PRIMARY KEY, a INT DEFAULT 5, s VARCHAR(5) DEFAULT 'x', n INT NOT NULL DEFAULT 3, t TIMESTAMP NULL DEFAULT CURRENT_TIMESTAMP, m INT, k INT NOT NULL, g INT DEFAULT (n * 10))")
	mustExec(t, db, ctx, "INSERT INTO ud VALUES (1, 1, 'q', 9, NULL, 4, 1, 0)")
	mustExec(t, db, ctx, "UPDATE ud SET a = DEFAULT, s = DEFAULT, n = DEFAULT, t = DEFAULT, m = DEFAULT, g = DEFAULT")
	if got := rowsToStr(t, db, ctx, "SELECT a, s, n, t IS NOT NULL, m, g FROM ud"); got != "5|x|3|true|NULL|30" {
		t.Fatalf("after SET = DEFAULT: %s", got)
	}
	mustExec(t, db, ctx, "UPDATE ud SET a = DEFAULT(n) + 1")
	if got := rowsToStr(t, db, ctx, "SELECT a FROM ud"); got != "4" {
		t.Fatalf("DEFAULT(n) + 1 = %s", got)
	}
	for _, q := range []string{"UPDATE ud SET k = DEFAULT", "UPDATE ud SET a = DEFAULT(k)"} {
		if _, err := db.Exec(ctx, q); err == nil || !strings.Contains(err.Error(), "doesn't have a default value") {
			t.Errorf("%s: err = %v, want 1364", q, err)
		}
	}
	mustExec(t, db, ctx, "INSERT INTO ud (id, a, k) VALUES (2, 0, 1) ON DUPLICATE KEY UPDATE a = DEFAULT")
	mustExec(t, db, ctx, "INSERT INTO ud (id, a, k) VALUES (2, 0, 1) ON DUPLICATE KEY UPDATE a = DEFAULT")
	if got := rowsToStr(t, db, ctx, "SELECT a FROM ud WHERE id = 2"); got != "5" {
		t.Fatalf("ODKU a = DEFAULT: %s", got)
	}
}

// TestUpdateSetIsSequential pins MySQL 8.4's results in a MySQL session: a
// single-table UPDATE (and ON DUPLICATE KEY UPDATE) assigns its SET items
// left to right, each reading the values assigned before it, while a
// multi-table UPDATE reads the rows as they were. Every item read the old
// row. The engine API keeps the SQL standard's rule (SET a = b, b = a
// swaps).
func TestUpdateSetIsSequential(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := mysqlUpdateSession()
	mustExec(t, db, ctx, "CREATE TABLE lr (id INT PRIMARY KEY, a INT, b INT)")
	mustExec(t, db, ctx, "INSERT INTO lr VALUES (1, 1, 1), (2, 2, 2)")
	steps := []struct{ q, want string }{
		{"UPDATE lr SET a = a + 10, b = a * 2", "1|11|22;2|12|24"},
		{"UPDATE lr SET b = a, a = b WHERE id = 1", "1|11|11;2|12|24"},
		{"UPDATE lr l JOIN lr r ON r.id = l.id SET l.a = 0, l.b = l.a + 1", "1|0|12;2|0|13"},
		{"INSERT INTO lr VALUES (1, 5, 5) ON DUPLICATE KEY UPDATE a = a + 10, b = a * 2", "1|10|20;2|0|13"},
		{"UPDATE lr SET a = 1, b = a + 1 ORDER BY id DESC LIMIT 1", "1|10|20;2|1|2"},
	}
	for _, s := range steps {
		mustExec(t, db, ctx, s.q)
		if got := rowsToStr(t, db, ctx, "SELECT * FROM lr ORDER BY id"); got != s.want {
			t.Fatalf("after %s: %s, want %s", s.q, got, s.want)
		}
	}
	mustExec(t, db, context.Background(), "UPDATE lr SET a = b, b = a WHERE id = 1")
	if got := rowsToStr(t, db, ctx, "SELECT a, b FROM lr WHERE id = 1"); got != "20|10" {
		t.Fatalf("engine API swap: %s, want 20|10", got)
	}
}
