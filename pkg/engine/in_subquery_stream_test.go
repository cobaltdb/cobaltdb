package engine

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// TestInSubqueryValuesStream checks `x IN (SELECT y ...)` answered from
// the subquery's first-column values (catalog_in_subquery.go: read
// through a row sink, integers sorted, a value set over them) against
// the same subquery made correlated, which runs for every outer row and
// compares x with each value in turn.
func TestInSubqueryValuesStream(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "in.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx := WithSession(context.Background(), NewSession())
	for _, tbl := range []string{"o", "s"} {
		if _, err := db.Exec(ctx, "CREATE TABLE "+tbl+" (id INT PRIMARY KEY, a INT, b VARCHAR(10) COLLATE utf8mb4_general_ci, x DECIMAL(8,2), f DOUBLE, u BIGINT UNSIGNED, t VARCHAR(20), KEY ka (a))"); err != nil {
			t.Fatal(err)
		}
	}
	fill := func(tbl string, n, mod int) {
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s VALUES ", tbl)
		for j := 0; j < n; j++ {
			if j > 0 {
				sb.WriteString(",")
			}
			a := fmt.Sprint(j%mod - 7)
			if j%11 == 0 {
				a = "NULL"
			}
			b := fmt.Sprintf("'b%d'", j%(mod+3))
			if j%2 == 0 {
				b = strings.ToUpper(b)
			}
			txt := fmt.Sprintf("'%d'", j%mod)
			switch j % 5 {
			case 1:
				txt = fmt.Sprintf("'%dx'", j%mod)
			case 2:
				txt = fmt.Sprintf("'%d.0'", j%mod)
			case 3:
				txt = "'abc'"
			}
			fmt.Fprintf(&sb, "(%d, %s, %s, %d.%d, %d.5, %d, %s)", j, a, b, j%mod, j%2*5, j%mod, uint64(1)<<63+uint64(j%mod), txt)
		}
		if _, err := db.Exec(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	fill("o", 200, 37)
	fill("s", 1000, 53)
	// Each WHERE holds %s where the correlated form adds its condition.
	wheres := []string{
		"o.a IN (SELECT a FROM s WHERE id > 100%s)",
		"o.a NOT IN (SELECT a FROM s WHERE id > 100 AND a > 10%s)",
		"o.a NOT IN (SELECT a FROM s WHERE a IS NOT NULL AND MOD(a, 3) = 0%s)",
		"o.id IN (SELECT a FROM s WHERE id < 20%s)",
		"o.id NOT IN (SELECT a + 30 FROM s WHERE id BETWEEN 1 AND 10%s)",
		"o.a IN (SELECT id - 7 FROM s WHERE MOD(id, 3) = 0%s)",
		"o.b IN (SELECT UPPER(b) FROM s WHERE MOD(id, 4) = 1%s)",
		"o.a IN (SELECT IF(id < 500, a, t) FROM s WHERE id > 1%s)",
		"(o.id NOT IN (SELECT a + 100 FROM s WHERE id > 1%s)) IS NULL",
		"o.b NOT IN (SELECT LOWER(b) FROM s WHERE MOD(id, 56) < 20%s)",
		"o.t IN (SELECT a FROM s WHERE id > 40%s)",
		"o.a IN (SELECT t FROM s WHERE id > 40%s)",
		"o.f IN (SELECT x + 0.5 FROM s WHERE id > 40%s)",
		"o.x IN (SELECT f - 0.5 FROM s WHERE id > 40%s)",
		"o.u IN (SELECT u FROM s WHERE MOD(id, 7) = 0%s)",
		"o.a IN (SELECT u - 9223372036854775808 FROM s WHERE id > 1%s)",
		"o.u NOT IN (SELECT a FROM s WHERE id > 1 AND a IS NOT NULL%s)",
		"o.f - 0.5 IN (SELECT a FROM s WHERE id > 1%s)",
		"o.t NOT IN (SELECT t FROM s WHERE MOD(id, 9) = 2 AND id < 200%s)",
		"(o.a IN (SELECT NULL FROM s WHERE id > 1%s)) IS NULL",
		"o.a NOT IN (SELECT a FROM s WHERE id < 0%s)",
		"o.a IN (SELECT a FROM s WHERE id > 100%s) AND o.b NOT IN (SELECT b FROM s WHERE id < 30%s)",
	}
	run := func(q string) (string, error) {
		rows, err := db.Query(ctx, q)
		if err != nil {
			return "", err
		}
		defer rows.Close()
		var sb strings.Builder
		for _, r := range rows.rows {
			fmt.Fprintln(&sb, r...)
		}
		return sb.String(), nil
	}
	for _, w := range wheres {
		n := strings.Count(w, "%s")
		plain := make([]interface{}, n)
		corr := make([]interface{}, n)
		for i := range plain {
			plain[i], corr[i] = "", " AND o.id = o.id"
		}
		for _, sel := range []string{"SELECT o.id FROM o WHERE %s ORDER BY o.id", "SELECT COUNT(*) FROM o WHERE %s"} {
			q := fmt.Sprintf(sel, fmt.Sprintf(w, plain...))
			want, werr := run(fmt.Sprintf(sel, fmt.Sprintf(w, corr...)))
			if werr != nil {
				t.Fatalf("%s: %v", q, werr)
			}
			if !strings.Contains(q, "< 0") && (want == "" || want == "0\n") {
				t.Errorf("%s: no rows; the case tests nothing", q)
			}
			for _, stream := range []bool{true, false} {
				restore := catalog.SetInSubqueryStreaming(stream)
				batches := catalog.InSubqueryStreamedBatches()
				got, err := run(q)
				streamed := catalog.InSubqueryStreamedBatches() - batches
				restore()
				if err != nil || got != want {
					t.Errorf("stream %v: %s:\n%.300s(%v), want\n%.300s", stream, q, got, err, want)
				}
				if stream == (streamed == 0) && !strings.Contains(q, "NULL FROM") && !strings.Contains(q, "< 0") {
					t.Errorf("stream %v: %s: %d batches through the sink", stream, q, streamed)
				}
				if streamed > 4 {
					t.Errorf("%s: %d batches: the subquery ran again", q, streamed)
				}
			}
		}
	}
	// Results under minInValueSetRows are compared value by value, the
	// correlated form's way too: check them against IN lists.
	for _, c := range [][2]string{
		{"SELECT o.id FROM o WHERE o.b IN (SELECT UPPER(b) FROM s WHERE id < 10 AND MOD(id, 2) = 1) ORDER BY o.id",
			"SELECT o.id FROM o WHERE o.b IN ('B1', 'B3', 'B5', 'B7', 'B9') ORDER BY o.id"},
		{"SELECT o.id FROM o WHERE (o.a NOT IN (SELECT a FROM s WHERE id < 13)) IS NULL ORDER BY o.id",
			"SELECT o.id FROM o WHERE o.a IS NULL OR o.a NOT IN (-6, -5, -4, -3, -2, -1, 0, 1, 2, 3, 5) ORDER BY o.id"},
	} {
		want, werr := run(c[1])
		got, err := run(c[0])
		if werr != nil || err != nil || got != want || want == "" {
			t.Errorf("%s:\n%.300s(%v), want\n%.300s(%v)", c[0], got, err, want, werr)
		}
	}
	for _, q := range []string{
		"SELECT COUNT(*) FROM o WHERE o.a IN (SELECT a, b FROM s)",
		"SELECT COUNT(*) FROM o WHERE o.a NOT IN (SELECT a, b FROM s WHERE id < 3)",
	} {
		for _, stream := range []bool{true, false} {
			restore := catalog.SetInSubqueryStreaming(stream)
			_, err := run(q)
			restore()
			if err == nil || !strings.Contains(err.Error(), "Operand should contain 1 column") {
				t.Errorf("stream %v: %s: error %v", stream, q, err)
			}
		}
	}
}
