package integration

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// Unqualified column names in nested subqueries resolve in the nearest
// query that has the column: the query's own tables, then each enclosing
// query outward, as MySQL resolves them
// (https://dev.mysql.com/doc/refman/8.4/en/correlated-subqueries.html).
// A name two outer columns share at the first scope that has it is
// ambiguous (1052), and a name no scope has is unknown (1054). The wanted
// results are MySQL 8.4.13's and 8.0.46's (the same on both), in the
// embedded API's form: EXISTS is a bool, errors carry the engine's text
// (the MySQL protocol sends 1052 "Column 'id' in field list is ambiguous"
// and 1242).

func deepCorrelationDB(t *testing.T) (*engine.DB, context.Context) {
	t.Helper()
	db, ctx := p2db(t)
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		`CREATE TABLE a (id INT PRIMARY KEY, x INT, j JSON, n INT)`,
		`CREATE TABLE b (id INT PRIMARY KEY, y INT, x INT)`,
		`CREATE TABLE c (cid INT PRIMARY KEY, x INT)`,
		`INSERT INTO a VALUES (1, 10, '{"k":1}', NULL), (2, 20, '[1,2]', 5)`,
		`INSERT INTO b VALUES (1, 100, 7), (2, 200, 8), (3, 300, 9)`,
		`INSERT INTO c VALUES (1, 1000), (2, 2000)`,
	} {
		mustExec(t, db, ctx, q)
	}
	return db, ctx
}

func TestDeepCorrelationResolvesNearestScope(t *testing.T) {
	db, ctx := deepCorrelationDB(t)
	for _, tc := range []struct{ name, sql, want string }{
		// The roadmap case (P01-DEEP-CORRELATION).
		{"two levels FROM-less", `SELECT (SELECT (SELECT id)) AS deep_id FROM a ORDER BY id`, "1;2"},
		{"three levels FROM-less", `SELECT (SELECT (SELECT (SELECT id))) FROM a ORDER BY id`, "1;2"},
		// The middle query's table has x: the innermost x is b.x.
		{"middle scope shadows outer", `SELECT (SELECT (SELECT x) FROM b WHERE b.id = 1) FROM a ORDER BY id`, "7;7"},
		// The innermost query's own table wins (b.id, b.x).
		{"local IN shadows outer", `SELECT (SELECT (SELECT COUNT(*) FROM b WHERE b.id IN (SELECT id))) FROM a ORDER BY id`, "3;3"},
		{"local EXISTS shadows outer", `SELECT (SELECT EXISTS (SELECT 1 FROM b WHERE b.y = x * 10)) FROM a ORDER BY id`, "false;false"},
		// c has no id: the innermost id skips c and reads a.
		{"skips a scope without the name", `SELECT (SELECT (SELECT id) FROM c WHERE cid = 1) FROM a ORDER BY id`, "1;2"},
		{"IN through a FROM-bearing scope", `SELECT a.id FROM a WHERE a.id IN (SELECT cid FROM c WHERE cid IN (SELECT id)) ORDER BY a.id`, "1;2"},
		{"EXISTS through a FROM-bearing scope", `SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM c WHERE EXISTS (SELECT 1 FROM b WHERE b.id = id AND cid = 1)) ORDER BY a.id`, "1;2"},
		{"EXISTS FROM-less", `SELECT a.id FROM a WHERE EXISTS (SELECT 1 FROM c WHERE EXISTS (SELECT 1 WHERE n IS NULL)) ORDER BY a.id`, "1"},
		{"IN FROM-less", `SELECT a.id FROM a WHERE 2 IN (SELECT (SELECT id)) ORDER BY a.id`, "2"},
		// Aliases and typed values: NULL stays NULL, JSON stays JSON.
		{"aliases", `SELECT (SELECT (SELECT id) AS v) AS w FROM a ORDER BY id`, "1;2"},
		{"NULL outer value", `SELECT (SELECT (SELECT n)) FROM a ORDER BY id`, "NULL;5"},
		{"JSON outer value", `SELECT (SELECT (SELECT JSON_TYPE(j))) FROM a ORDER BY id`, "OBJECT;ARRAY"},
		// Qualified controls.
		{"qualified two levels", `SELECT (SELECT (SELECT a.x)) FROM a ORDER BY id`, "10;20"},
		{"qualified alias shadowing", `SELECT id, (SELECT (SELECT 1 FROM b WHERE b.id = a2.id) FROM a AS a2 WHERE a2.id = a.id) FROM a ORDER BY id`, "1|1;2|1"},
		// One level stays as it was.
		{"one level", `SELECT (SELECT id + 1) FROM a ORDER BY id`, "2;3"},
	} {
		if got := rowsToStr(t, db, ctx, tc.sql); got != tc.want {
			t.Errorf("%s: %s = %q, want %q", tc.name, tc.sql, got, tc.want)
		}
	}
}

func TestDeepCorrelationErrors(t *testing.T) {
	db, ctx := deepCorrelationDB(t)
	for _, tc := range []struct{ name, sql, want string }{
		// a.id and b.id: ambiguous at the first scope that has id.
		{"ambiguous outer", `SELECT (SELECT (SELECT id)) FROM a, b WHERE a.id = b.id ORDER BY a.id`, "ambiguous column name: id in field list"},
		{"ambiguous outer, WHERE", `SELECT a.id FROM a, b WHERE a.id = b.id AND EXISTS (SELECT 1 FROM c WHERE EXISTS (SELECT 1 WHERE id = 1))`, "ambiguous column name: id in where clause"},
		{"ambiguous one level", `SELECT (SELECT id) FROM a, b WHERE a.id = b.id ORDER BY a.id`, "ambiguous column name: id in field list"},
		{"no such column", `SELECT (SELECT (SELECT nosuch)) FROM a ORDER BY id`, "nosuch"},
		// c.x = x reads c.x locally: every c row, more than one.
		{"local name wins", `SELECT (SELECT (SELECT cid FROM c WHERE c.x = x)) FROM a ORDER BY id`, "returned 2 rows"},
	} {
		got := rowsToStr(t, db, ctx, tc.sql)
		if !strings.HasPrefix(got, "ERR:") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: %s = %q, want an error containing %q", tc.name, tc.sql, got, tc.want)
		}
	}
	if got := rowsToStr(t, db, ctx, `SELECT (SELECT (SELECT x) FROM b WHERE b.id = 2) FROM a, c WHERE a.id = c.cid ORDER BY a.id`); got != "8;8" {
		t.Errorf("a nearer scope's column hides an outer ambiguity: %q", got)
	}
}

// One prepared statement executed again and again with other rows and
// arguments, and from several sessions at once, must not keep any
// execution's outer values in the shared statement.
func TestDeepCorrelationPreparedAndConcurrent(t *testing.T) {
	db, ctx := deepCorrelationDB(t)
	const q = `SELECT (SELECT (SELECT id + ?)) FROM a WHERE id >= ? ORDER BY id`
	run := func(ctx context.Context, add, from int) (string, error) {
		rows, err := db.Query(ctx, q, add, from)
		if err != nil {
			return "", err
		}
		defer func() { _ = rows.Close() }()
		var out []string
		for rows.Next() {
			var v interface{}
			if err := rows.Scan(&v); err != nil {
				return "", err
			}
			out = append(out, fmt.Sprint(v))
		}
		return strings.Join(out, ";"), nil
	}
	for i, tc := range []struct {
		add, from int
		want      string
	}{{0, 1, "1;2"}, {10, 2, "12"}, {100, 1, "101;102"}, {0, 3, ""}, {1, 1, "2;3"}} {
		got, err := run(ctx, tc.add, tc.from)
		if err != nil || got != tc.want {
			t.Fatalf("execution %d (%d, %d): %q, %v; want %q", i, tc.add, tc.from, got, err, tc.want)
		}
	}
	mustExec(t, db, ctx, `INSERT INTO a VALUES (3, 30, NULL, NULL)`)
	if got, err := run(ctx, 0, 1); err != nil || got != "1;2;3" {
		t.Fatalf("after a new row: %q, %v", got, err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			sctx := engine.WithSession(context.Background(), engine.NewSession())
			for i := 0; i < 50; i++ {
				want := fmt.Sprintf("%d;%d;%d", 1+g, 2+g, 3+g)
				if got, err := run(sctx, g, 1); err != nil || got != want {
					errs <- fmt.Errorf("session %d run %d: %q, %v; want %q", g, i, got, err, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
