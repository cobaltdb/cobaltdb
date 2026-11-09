package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// ALTER TABLE ADD COLUMN backfilled existing rows with the DEFAULT as
// written: Laravel's `boolean('x')->default(0)` emits DEFAULT '0', so a
// TINYINT column held the text '0' in old rows and the number 0 in new
// ones (Snipe-IT's status_labels; mysqldump wrote '0', JSON_ARRAY "0").
// MySQL 8.4 gives [0, 5, 1.50, "7"] for both rows (DECIMAL is stored as
// REAL here).
func TestAddColumnDefaultIsStoredAsColumnType(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE t (id INT PRIMARY KEY)",
		"INSERT INTO t VALUES (1)",
		"ALTER TABLE t ADD c TINYINT(1) DEFAULT '0', ADD d INT NOT NULL DEFAULT '5', ADD e DECIMAL(5,2) DEFAULT '1.5', ADD f VARCHAR(5) DEFAULT 7",
		"INSERT INTO t (id) VALUES (2)",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	got := rowsToStr(t, db, ctx, "SELECT id, JSON_ARRAY(c, d, e, f) FROM t ORDER BY id")
	want := `1|[0,5,1.5,"7"];2|[0,5,1.5,"7"]`
	if got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

// An unqualified ORDER BY or GROUP BY name in a join resolves to the
// select list first, and a qualified star stands for its table's columns:
// Snipe-IT's asset list (`SELECT assets.* FROM assets JOIN status_labels
// ... ORDER BY id`) failed with "Column 'id' is ambiguous". Expected
// results are MySQL 8.4's; a bare * stays ambiguous there too.
func TestOrderByNameThroughQualifiedStar(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE za (id INT PRIMARY KEY, s INT, n VARCHAR(5))",
		"CREATE TABLE zb (id INT PRIMARY KEY, n VARCHAR(5))",
		"INSERT INTO za VALUES (1, 2, 'x'), (2, 1, 'y'), (3, 1, 'z')",
		"INSERT INTO zb VALUES (1, 'p'), (2, 'q')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT za.* FROM za JOIN zb ON zb.id = za.s ORDER BY id DESC", "3|1|z;2|1|y;1|2|x"},
		{"SELECT a.* FROM za a JOIN zb b ON b.id = a.s AND b.n = 'p' ORDER BY id LIMIT 1", "2|1|y"},
		{"SELECT zb.*, za.id AS aid FROM za JOIN zb ON zb.id = za.s ORDER BY id, aid", "1|p|2;1|p|3;2|q|1"},
		{"SELECT za.* FROM za JOIN zb ON zb.id = za.s GROUP BY id ORDER BY id", "1|2|x;2|1|y;3|1|z"},
	} {
		if got := rowsToStr(t, db, ctx, tc.q); got != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.q, got, tc.want)
		}
	}
	if got := rowsToStr(t, db, ctx, "SELECT * FROM za JOIN zb ON zb.id = za.s ORDER BY id"); !strings.HasPrefix(got, "ERR:") {
		t.Errorf("bare star: got %s, want an ambiguity error", got)
	}
}

// An aliased table is named by its alias only: in `SELECT za.* FROM za
// LEFT JOIN za AS z2 ...` the star is the first copy's columns. The engine
// also expanded it to z2's, so a client reading the row by column name got
// z2's NULLs (Snipe-IT's asset search returned assets with id 0). MySQL
// 8.4 returns three columns here, in every join shape.
func TestQualifiedStarIgnoresAliasedCopies(t *testing.T) {
	opts := engine.DefaultOptions()
	opts.InMemory = true
	db, err := engine.Open(":memory:", opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	for _, s := range []string{
		"CREATE TABLE za (id INT PRIMARY KEY, s INT, n VARCHAR(5))",
		"CREATE TABLE zb (id INT PRIMARY KEY, n VARCHAR(5))",
		"INSERT INTO za VALUES (1, 2, 'x'), (2, 1, 'y'), (3, 1, 'z')",
		"INSERT INTO zb VALUES (1, 'p'), (2, 'q')",
	} {
		if _, err := db.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
	for _, tc := range []struct{ q, want string }{
		{"SELECT za.* FROM za LEFT JOIN za AS z2 ON z2.id = za.s + 5 WHERE za.id = 1", "1|2|x"},
		{"SELECT za.* FROM za LEFT JOIN za AS z2 ON z2.id = za.s JOIN zb ON zb.id = za.s WHERE za.id = 2", "2|1|y"},
		{"SELECT z2.* FROM za LEFT JOIN za AS z2 ON z2.id = za.s WHERE za.id = 1", "2|1|y"},
		{"SELECT za.*, z2.n FROM za LEFT JOIN za AS z2 ON z2.id = za.s WHERE za.id = 3", "3|1|z|x"},
		{"SELECT za.* FROM za JOIN zb ON zb.id = za.s LEFT JOIN za AS z2 ON z2.id = za.s WHERE za.n LIKE ? OR z2.n LIKE ? ORDER BY id DESC LIMIT 2", "3|1|z;2|1|y"},
		{"SELECT COUNT(*) FROM (SELECT za.* FROM za LEFT JOIN za AS z2 ON z2.id = za.s) d", "3"},
	} {
		rows, err := db.Query(ctx, tc.q, "%", "%")
		if strings.Count(tc.q, "?") == 0 {
			rows, err = db.Query(ctx, tc.q)
		}
		if err != nil {
			t.Errorf("%s: %v", tc.q, err)
			continue
		}
		var out []string
		cols := rows.Columns()
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			cells := make([]string, len(vals))
			for i, v := range vals {
				cells[i] = fmt.Sprint(v)
			}
			out = append(out, strings.Join(cells, "|"))
		}
		_ = rows.Close()
		if got := strings.Join(out, ";"); got != tc.want {
			t.Errorf("%s:\n got %s (%d columns)\nwant %s", tc.q, got, len(cols), tc.want)
		}
	}
}
