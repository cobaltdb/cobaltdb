package integration

import (
	"fmt"
	"strings"
	"testing"
)

// TestExistsProbeMatchesSemiJoin pins correlated EXISTS under LIMIT, whose
// first outer rows probe the inner column's index instead of building the
// whole inner result: every LIMIT/OFFSET page (with and without ORDER BY,
// EXISTS and NOT EXISTS, with an outer WHERE) is the unlimited result
// sliced.
func TestExistsProbeMatchesSemiJoin(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	mustExec(t, db, ctx, "CREATE TABLE posts (id INT PRIMARY KEY, st INT)")
	mustExec(t, db, ctx, "CREATE TABLE comments (id INT PRIMARY KEY, post_id INT, ok INT, KEY (post_id))")
	var pv, cv []string
	for i := 1; i <= 3000; i++ {
		pv = append(pv, fmt.Sprintf("(%d, %d)", i, i%3))
		if i%2 == 0 {
			cv = append(cv, fmt.Sprintf("(%d, %d, %d)", i, (i*7)%3001, i%5))
		}
	}
	mustExec(t, db, ctx, "INSERT INTO posts VALUES "+strings.Join(pv, ","))
	mustExec(t, db, ctx, "INSERT INTO comments VALUES "+strings.Join(cv, ","))
	for _, cond := range []string{
		"EXISTS (SELECT 1 FROM comments c WHERE c.post_id = posts.id AND c.ok = 1)",
		"NOT EXISTS (SELECT 1 FROM comments c WHERE c.post_id = posts.id AND c.ok > 2)",
		"st = 1 AND EXISTS (SELECT 1 FROM comments WHERE comments.post_id = posts.id)",
	} {
		for _, order := range []string{"", " ORDER BY id DESC"} {
			base := "SELECT id FROM posts WHERE " + cond + order
			all := strings.Split(rowsToStr(t, db, ctx, base), ";")
			if len(all) < 50 {
				t.Fatalf("%s: only %d rows", base, len(all))
			}
			for _, lo := range [][2]int{{1, 0}, {20, 0}, {20, 40}, {200, 5}} {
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
	}
}
