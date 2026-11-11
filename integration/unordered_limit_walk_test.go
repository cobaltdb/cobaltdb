package integration

import (
	"fmt"
	"strings"
	"testing"
)

// TestUnorderedLimitMatchesFullScan pins SELECT ... LIMIT n [OFFSET m]
// without ORDER BY served by walking the table's sorted keys: the rows are
// the full scan's rows (key order) sliced, with WHERE filters, OFFSET,
// deleted rows, integer, text and no primary keys.
func TestUnorderedLimitMatchesFullScan(t *testing.T) {
	db, ctx := p2db(t)
	defer func() { _ = db.Close() }()
	for _, s := range []string{
		"CREATE TABLE ti (id INT PRIMARY KEY, v INT)",
		"CREATE TABLE ts (k VARCHAR(10) PRIMARY KEY, v INT)",
		"CREATE TABLE tn (a INT, v INT)",
	} {
		mustExec(t, db, ctx, s)
	}
	var vi, vs, vn []string
	for i := 1; i <= 300; i++ {
		vi = append(vi, fmt.Sprintf("(%d, %d)", i*7%307, i%5))
		vs = append(vs, fmt.Sprintf("('k%03d', %d)", i*13%307, i%5))
		vn = append(vn, fmt.Sprintf("(%d, %d)", i, i%5))
	}
	mustExec(t, db, ctx, "INSERT INTO ti VALUES "+strings.Join(vi, ","))
	mustExec(t, db, ctx, "INSERT INTO ts VALUES "+strings.Join(vs, ","))
	mustExec(t, db, ctx, "INSERT INTO tn VALUES "+strings.Join(vn, ","))
	mustExec(t, db, ctx, "DELETE FROM ti WHERE v = 3")
	mustExec(t, db, ctx, "DELETE FROM ts WHERE v = 3")
	mustExec(t, db, ctx, "DELETE FROM tn WHERE v = 3")
	for _, table := range []string{"ti", "ts", "tn"} {
		for _, where := range []string{"", " WHERE v = 1", " WHERE v <> 2"} {
			all := strings.Split(rowsToStr(t, db, ctx, "SELECT * FROM "+table+where), ";")
			for _, lo := range [][2]int{{1, 0}, {5, 0}, {7, 3}, {20, 50}, {500, 0}, {3, 1000}} {
				want := ""
				if lo[1] < len(all) {
					end := lo[1] + lo[0]
					if end > len(all) {
						end = len(all)
					}
					want = strings.Join(all[lo[1]:end], ";")
				}
				q := fmt.Sprintf("SELECT * FROM %s%s LIMIT %d OFFSET %d", table, where, lo[0], lo[1])
				if got := rowsToStr(t, db, ctx, q); got != want {
					t.Errorf("%s:\n got %s\nwant %s", q, got, want)
				}
			}
		}
	}
}
