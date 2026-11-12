package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestSetColumnTextValues pins MySQL 8.4's results for text written to a
// SET column: members are stored in declaration order, once each, spelled
// as declared, a part's trailing spaces do not count and a numeric text
// names members by bits; an unknown or empty part is 1265 in strict mode,
// and non-strict sessions and INSERT IGNORE keep the members named. Such
// text was stored as given ('bogus', 'hot,new,hot').
func TestSetColumnTextValues(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := engine.WithSession(context.Background(), engine.NewSession())
	mustExec(t, db, ctx, "CREATE TABLE st (id INT PRIMARY KEY, s SET('new','Sale','hot'))")
	mustExec(t, db, ctx, "INSERT INTO st VALUES (1, 'hot,new,hot'), (2, 'SALE'), (3, ''), (4, 'hot '), (5, '3')")
	if got := rowsToStr(t, db, ctx, "SELECT id, s, s + 0 FROM st ORDER BY id"); got != "1|new,hot|5;2|Sale|2;3||0;4|hot|4;5|new,Sale|3" {
		t.Fatalf("stored = %s", got)
	}
	for _, v := range []string{"bogus", "new,bogus", "new,", ",new", "new, hot"} {
		_, err := db.Exec(ctx, "INSERT INTO st VALUES (9, '"+v+"')")
		if err == nil || !strings.Contains(err.Error(), "Data truncated") {
			t.Errorf("INSERT %q: err = %v, want Data truncated", v, err)
		}
	}
	if _, err := db.Exec(ctx, "UPDATE st SET s = 'x' WHERE id = 1"); err == nil {
		t.Error("UPDATE to an unknown member succeeded")
	}
	mustExec(t, db, ctx, "INSERT IGNORE INTO st VALUES (12, 'hot,zz')")
	mustExec(t, db, ctx, "SET SESSION sql_mode = ''")
	mustExec(t, db, ctx, "INSERT INTO st VALUES (10, 'new,bogus,hot'), (11, 'bogus'), (13, 'new, hot')")
	if got := rowsToStr(t, db, ctx, "SELECT id, s FROM st WHERE id >= 10 ORDER BY id"); got != "10|new,hot;11|;12|hot;13|new" {
		t.Errorf("lenient = %s", got)
	}
}

// TestDecimalModulo pins MySQL 8.4's results: % and MOD of DECIMAL
// operands are exact (10.99 % 1 was 0.9900000000000002, MOD(2.5, 0.1) was
// 0.1), and integers past 2^53 keep every digit in MOD.
func TestDecimalModulo(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE dm (id INT PRIMARY KEY, p DECIMAL(8,2), q DECIMAL(6,3))")
	mustExec(t, db, ctx, "INSERT INTO dm VALUES (1, 10.99, 2.5), (2, -21.45, 0.125)")
	cases := []struct{ q, want string }{
		{"SELECT p % 1, MOD(q, 0.1), p % q FROM dm WHERE id = 1", "0.99|0|0.99"},
		{"SELECT p % 1, MOD(p, 3), p % q FROM dm WHERE id = 2", "-0.45|-0.45|-0.075"},
		{"SELECT 5.25 % 0.5, 1.1 % 0.3, MOD(9007199254740993, 2), MOD(-7, 2)", "0.25|0.2|1|-1"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
