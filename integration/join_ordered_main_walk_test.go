package integration

import (
	"fmt"
	"strings"
	"testing"
)

// TestLeftJoinPageByMainKeyMatchesFullJoin pins pages of a LEFT-joined
// list ordered by the main table's primary key, whose main rows come from
// an ordered key walk: every LIMIT/OFFSET page (several joined rows per
// main row, ASC and DESC, main-table WHERE, unqualified main columns) is
// the full ordered join sliced, and shapes the walk must not serve (a
// WHERE on the joined table, INNER JOIN) are unchanged.
func TestLeftJoinPageByMainKeyMatchesFullJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE posts (id INT PRIMARY KEY, status VARCHAR(10), title VARCHAR(10), KEY (status))")
	mustExec(t, db, ctx, "CREATE TABLE comments (cid INT PRIMARY KEY, post_id INT, body VARCHAR(10), KEY (post_id))")
	var pv, cv []string
	for i := 1; i <= 3000; i++ {
		st := "draft"
		if i%3 == 0 {
			st = "pub"
		}
		pv = append(pv, fmt.Sprintf("(%d, '%s', 't%d')", i, st, i))
		for k := 0; k < i%4; k++ {
			cv = append(cv, fmt.Sprintf("(%d, %d, 'b%d_%d')", i*10+k, i, i, k))
		}
	}
	mustExec(t, db, ctx, "INSERT INTO posts VALUES "+strings.Join(pv, ","))
	mustExec(t, db, ctx, "INSERT INTO comments VALUES "+strings.Join(cv, ","))
	for _, base := range []string{
		"SELECT p.id, c.body FROM posts p LEFT JOIN comments c ON c.post_id = p.id WHERE p.status = 'pub' ORDER BY p.id DESC",
		"SELECT p.id, c.body FROM posts p LEFT JOIN comments c ON c.post_id = p.id WHERE status = 'draft' AND title <> 't7' ORDER BY id",
		"SELECT p.id, c.body FROM posts p LEFT JOIN comments c ON c.post_id = p.id ORDER BY p.id DESC",
		"SELECT p.id, c.body FROM posts p LEFT JOIN comments c ON c.post_id = p.id WHERE c.body IS NULL ORDER BY p.id DESC",
		"SELECT p.id, c.body FROM posts p JOIN comments c ON c.post_id = p.id WHERE p.status = 'pub' ORDER BY p.id DESC",
	} {
		all := strings.Split(rowsToStr(t, db, ctx, base), ";")
		for _, lo := range [][2]int{{1, 0}, {20, 0}, {20, 7}, {50, 100}} {
			end := lo[1] + lo[0]
			if end > len(all) {
				end = len(all)
			}
			want := strings.Join(all[lo[1]:end], ";")
			q := fmt.Sprintf("%s LIMIT %d OFFSET %d", base, lo[0], lo[1])
			if got := rowsToStr(t, db, ctx, q); got != want {
				t.Errorf("%s:\n got %s\nwant %s", q, got, want)
			}
		}
	}
	// A transaction's own rows count.
	tx, err := db.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "INSERT INTO posts VALUES (5000, 'pub', 'new')"); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, "SELECT p.id FROM posts p LEFT JOIN comments c ON c.post_id = p.id WHERE p.status = 'pub' ORDER BY p.id DESC LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	var top int64
	if rows.Next() {
		_ = rows.Scan(&top)
	}
	_ = rows.Close()
	_ = tx.Rollback()
	if top != 5000 {
		t.Fatalf("in transaction top = %d, want 5000", top)
	}
}
