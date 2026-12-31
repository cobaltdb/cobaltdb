package engine

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/catalog"
)

// The relevance statistics counted through the postings (one boolean
// MATCH per word) equal those of the full read of every row: deleted and
// changed rows, which the postings keep until a rebuild, a transaction's
// own uncommitted writes, repeated, short, stop and unknown words, and the
// shapes that still read every row (prefixes, phrases, groups).
func TestFullTextStatsByWordMatchScan(t *testing.T) {
	db, err := Open(filepath.Join(t.TempDir(), "f.db"), DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := db.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	vocab := []string{"alpha", "beta", "gamma", "delta", "omega", "sigma", "kappa", "lambda",
		"zeta", "theta", "the", "and", "ab", "x", "cobalt", "engine", "page", "tree", "wal", "lock"}
	rng := rand.New(rand.NewSource(3))
	text := func(n int) string {
		w := make([]string, n)
		for i := range w {
			// skewed: early words are common
			w[i] = vocab[int(float64(len(vocab))*rng.Float64()*rng.Float64())]
		}
		return strings.Join(w, " ")
	}
	exec("CREATE TABLE docs (id INT PRIMARY KEY, title VARCHAR(100), body TEXT, FULLTEXT KEY ft (title, body))")
	for b := 0; b < 600; b += 100 {
		var vals []string
		for i := b; i < b+100; i++ {
			body := "'" + text(1+rng.Intn(12)) + "'"
			if rng.Intn(15) == 0 {
				body = "NULL"
			}
			vals = append(vals, fmt.Sprintf("(%d, '%s', %s)", i, text(2), body))
		}
		exec("INSERT INTO docs VALUES " + strings.Join(vals, ", "))
	}
	pattern := func() (string, string) {
		if rng.Intn(3) == 0 {
			var p []string
			for i := 0; i < 1+rng.Intn(3); i++ {
				w := vocab[rng.Intn(len(vocab))]
				switch rng.Intn(8) {
				case 0:
					w = "+" + w
				case 1:
					w = "-" + w
				case 2:
					w = w[:2] + "*"
				case 3:
					w = `"` + w + " " + vocab[rng.Intn(len(vocab))] + `"`
				}
				p = append(p, w)
			}
			return strings.Join(p, " "), " IN BOOLEAN MODE"
		}
		var p []string
		for i := 0; i < 1+rng.Intn(3); i++ {
			p = append(p, vocab[rng.Intn(len(vocab))])
		}
		if rng.Intn(5) == 0 {
			p = append(p, p[0], "nosuchword")
		}
		return strings.Join(p, " "), ""
	}
	read := func(sql string) string {
		t.Helper()
		rows, err := db.Query(ctx, sql)
		if err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		defer rows.Close()
		var out []string
		for rows.Next() {
			var id int64
			var r float64
			if err := rows.Scan(&id, &r); err != nil {
				t.Fatal(err)
			}
			out = append(out, fmt.Sprintf("%d:%.9g", id, r))
		}
		return strings.Join(out, " ")
	}
	compare := func(stage string, n int) {
		t.Helper()
		for i := 0; i < n; i++ {
			p, mode := pattern()
			m := fmt.Sprintf("MATCH(title, body) AGAINST ('%s'%s)", p, mode)
			for _, sql := range []string{
				"SELECT id, " + m + " AS r FROM docs WHERE " + m + " ORDER BY r DESC, id LIMIT 20",
				"SELECT id, " + m + " FROM docs WHERE id % 7 = 3 ORDER BY id",
			} {
				got := read(sql)
				restore := catalog.SetFullTextStatsByWord(false)
				want := read(sql)
				restore()
				if got != want {
					t.Fatalf("%s: %s\ngot  %s\nwant %s", stage, sql, got, want)
				}
			}
		}
	}
	compare("loaded", 120)
	for i := 0; i < 80; i++ {
		switch rng.Intn(3) {
		case 0:
			exec(fmt.Sprintf("DELETE FROM docs WHERE id = %d", rng.Intn(600)))
		default:
			exec(fmt.Sprintf("UPDATE docs SET body = '%s' WHERE id = %d", text(3), rng.Intn(600)))
		}
	}
	compare("after writes", 120)

	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	for i := 0; i < 30; i++ {
		switch rng.Intn(3) {
		case 0:
			_, err = tx.Exec(ctx, fmt.Sprintf("DELETE FROM docs WHERE id = %d", rng.Intn(600)))
		case 1:
			_, err = tx.Exec(ctx, fmt.Sprintf("UPDATE docs SET title = '%s' WHERE id = %d", text(2), rng.Intn(600)))
		default:
			_, err = tx.Exec(ctx, fmt.Sprintf("INSERT INTO docs VALUES (%d, '%s', '%s')", 1000+i, text(2), text(5)))
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 60; i++ {
		p, mode := pattern()
		m := fmt.Sprintf("MATCH(title, body) AGAINST ('%s'%s)", p, mode)
		sql := "SELECT id, " + m + " AS r FROM docs WHERE " + m + " ORDER BY r DESC, id LIMIT 20"
		txRead := func() string {
			rows, err := tx.Query(ctx, sql)
			if err != nil {
				t.Fatalf("%s: %v", sql, err)
			}
			defer rows.Close()
			var out []string
			for rows.Next() {
				var id int64
				var r float64
				if err := rows.Scan(&id, &r); err != nil {
					t.Fatal(err)
				}
				out = append(out, fmt.Sprintf("%d:%.9g", id, r))
			}
			return strings.Join(out, " ")
		}
		got := txRead()
		restore := catalog.SetFullTextStatsByWord(false)
		want := txRead()
		restore()
		if got != want {
			t.Fatalf("in transaction: %s\ngot  %s\nwant %s", sql, got, want)
		}
	}
}
