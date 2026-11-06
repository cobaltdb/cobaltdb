package catalog

import (
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/query"
)

// `WHERE status = ? ORDER BY created_at DESC LIMIT 20` took every row the
// status index gave (a third of the table) and sorted them: 93 ms on
// 200,000 rows. When the value has that many entries the ORDER BY
// column's order is walked instead, stopping at LIMIT (2 ms); a selective
// equality keeps the lookup. Both must return the same rows.
func TestOrderedWalkReplacesBroadEquality(t *testing.T) {
	cat := newTestCatalog(t)
	for _, sql := range []string{
		"CREATE TABLE posts (id INT PRIMARY KEY, uid INT, status TEXT, created TEXT NOT NULL)",
		"CREATE INDEX posts_status ON posts (status)",
		"CREATE INDEX posts_uid ON posts (uid)",
		"CREATE INDEX posts_created ON posts (created)",
	} {
		if _, err := cat.ExecuteQuery(sql); err != nil {
			t.Fatal(err)
		}
	}
	statuses := []string{"draft", "published", "archived"}
	for b := 0; b < 6; b++ {
		var sb strings.Builder
		sb.WriteString("INSERT INTO posts VALUES ")
		for i := b * 1000; i < (b+1)*1000; i++ {
			if i > b*1000 {
				sb.WriteByte(',')
			}
			fmt.Fprintf(&sb, "(%d, %d, '%s', '2024-01-01 %02d:%02d:%02d')", i, i%500, statuses[i%3], i/3600, i/60%60, i%60)
		}
		if _, err := cat.ExecuteQuery(sb.String()); err != nil {
			t.Fatal(err)
		}
	}
	run := func(sql string) (string, *query.SelectStmt) {
		t.Helper()
		parsed, err := query.Parse(sql)
		if err != nil {
			t.Fatal(err)
		}
		stmt := parsed.(*query.SelectStmt)
		_, rows, err := cat.Select(stmt, nil)
		if err != nil {
			t.Fatal(sql, err)
		}
		var ids []string
		for _, r := range rows {
			ids = append(ids, fmt.Sprint(r[0]))
		}
		return strings.Join(ids, ","), stmt
	}
	table := cat.tables["posts"]
	for _, c := range []struct {
		where, order string
		walk         bool
	}{
		{"status = 'published'", "created DESC", true},
		{"status = 'draft'", "created", true},
		{"status = 'archived'", "id DESC", true},
		{"uid = 7", "created DESC", false}, // 12 rows: the lookup stays
	} {
		got, stmt := run("SELECT id FROM posts WHERE " + c.where + " ORDER BY " + c.order + " LIMIT 5")
		// The same rows from every match, sorted (no LIMIT shape).
		all, _ := run("SELECT id FROM posts WHERE " + c.where + " ORDER BY " + c.order + ", id")
		if want := strings.Join(strings.Split(all, ",")[:5], ","); got != want {
			t.Errorf("%s ORDER BY %s: %s, want %s", c.where, c.order, got, want)
		}
		cat.mu.RLock()
		keys, walked := cat.orderedWalkBeforeLookup(table, stmt, nil, false)
		cat.mu.RUnlock()
		if walked != c.walk {
			t.Errorf("%s ORDER BY %s: walked %v, want %v", c.where, c.order, walked, c.walk)
		}
		if walked && len(keys) > 64 {
			t.Errorf("%s: the walk returned %d candidates", c.where, len(keys))
		}
	}
}
