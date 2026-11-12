package integration

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestBatchedOrderedJoinMatchesFullJoin pins pages of joined lists
// ordered by a main-table column (primary key or an indexed DATETIME),
// run over growing batches of main rows: INNER joins that drop main rows,
// a WHERE on the joined table that keeps few rows (several rounds),
// OFFSET, LEFT joins, and a subquery with its own join in the select list
// give the full join's rows sliced.
func TestBatchedOrderedJoinMatchesFullJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE users (id INT PRIMARY KEY, name VARCHAR(10), active INT)")
	mustExec(t, db, ctx, "CREATE TABLE posts (id INT PRIMARY KEY, user_id INT, created_at DATETIME, status VARCHAR(10), KEY (created_at), KEY (status))")
	var uv, pv []string
	for i := 1; i <= 300; i++ {
		if i%7 != 0 { // users 7, 14, ... are missing: INNER joins drop their posts
			uv = append(uv, fmt.Sprintf("(%d, 'u%d', %d)", i, i, i%2))
		}
	}
	base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 1; i <= 6000; i++ {
		ts := base.Add(time.Duration((i*7919)%6007) * time.Minute).Format("2006-01-02 15:04:05")
		st := "draft"
		if i%3 == 0 {
			st = "pub"
		}
		pv = append(pv, fmt.Sprintf("(%d, %d, '%s', '%s')", i, i%300+1, ts, st))
	}
	mustExec(t, db, ctx, "INSERT INTO users VALUES "+strings.Join(uv, ","))
	mustExec(t, db, ctx, "INSERT INTO posts VALUES "+strings.Join(pv, ","))
	for _, base := range []string{
		"SELECT p.id, u.name FROM posts p JOIN users u ON u.id = p.user_id ORDER BY p.created_at DESC",
		"SELECT p.id, u.name FROM posts p JOIN users u ON u.id = p.user_id ORDER BY p.id",
		"SELECT p.id, u.name FROM posts p JOIN users u ON u.id = p.user_id WHERE u.active = 1 AND u.id < 20 ORDER BY p.created_at",
		"SELECT p.id, u.name FROM posts p LEFT JOIN users u ON u.id = p.user_id WHERE p.status = 'pub' ORDER BY p.created_at DESC",
		"SELECT p.id, (SELECT COUNT(*) FROM posts q JOIN users w ON w.id = q.user_id WHERE q.user_id = p.user_id) AS n FROM posts p JOIN users u ON u.id = p.user_id ORDER BY p.id DESC",
	} {
		all := strings.Split(rowsToStr(t, db, ctx, base), ";")
		for _, lo := range [][2]int{{1, 0}, {20, 0}, {20, 33}, {200, 150}} {
			end := lo[1] + lo[0]
			if end > len(all) {
				end = len(all)
			}
			want := strings.Join(all[lo[1]:end], ";")
			q := fmt.Sprintf("%s LIMIT %d OFFSET %d", base, lo[0], lo[1])
			if got := rowsToStr(t, db, ctx, q); got != want {
				t.Errorf("%s:\n got %.200s\nwant %.200s", q, got, want)
			}
		}
	}
}
