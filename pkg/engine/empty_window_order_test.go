package engine

import (
	"strings"
	"testing"
)

// TestEmptyWindowsFollowOrderBy: windows that all have an empty OVER ()
// meet the rows in the statement's ORDER BY order, as MySQL sorts them
// first (also a join ordered by its first table), and frames whose end
// comes before their start are MySQL's 3584/3585/3586 or a syntax error.
func TestEmptyWindowsFollowOrderBy(t *testing.T) {
	db, ctx := mysqlWriteSession(t)
	execAll(t, db, ctx, "CREATE TABLE ew (id INT PRIMARY KEY, g VARCHAR(5))",
		"INSERT INTO ew VALUES (1,'a'),(2,'a'),(3,'b'),(4,'b'),(5,'c')")
	for q, want := range map[string]string{
		"SELECT id, ROW_NUMBER() OVER () FROM ew ORDER BY id DESC":                                   "5,1 4,2 3,3 2,4 1,5",
		"SELECT id, ROW_NUMBER() OVER () FROM ew ORDER BY g DESC, id":                                "5,1 3,2 4,3 1,4 2,5",
		"SELECT id, LAG(id) OVER () FROM ew ORDER BY id DESC LIMIT 3":                                "5,<nil> 4,5 3,4",
		"SELECT a.id, ROW_NUMBER() OVER () FROM ew a JOIN ew b ON a.id = b.id ORDER BY a.id DESC":    "5,1 4,2 3,3 2,4 1,5",
		"SELECT a.id, ROW_NUMBER() OVER () FROM ew a JOIN ew b ON a.id = b.id ORDER BY b.id DESC":    "5,5 4,4 3,3 2,2 1,1",
		"SELECT id, ROW_NUMBER() OVER () r FROM ew ORDER BY r DESC":                                  "5,5 4,4 3,3 2,2 1,1",
		"SELECT id, ROW_NUMBER() OVER (), RANK() OVER (ORDER BY g) FROM ew ORDER BY id DESC LIMIT 2": "5,5,5 4,4,3",
	} {
		if got := queryRowsText(t, db, ctx, q); got != want {
			t.Errorf("%s: %q, want %q", q, got, want)
		}
	}
	for q, want := range map[string]string{
		"SELECT SUM(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND 1 PRECEDING) FROM ew":         "frame start or end is negative",
		"SELECT SUM(id) OVER (ORDER BY id ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM ew":         "frame start or end is negative",
		"SELECT SUM(id) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED FOLLOWING AND CURRENT ROW) FROM ew": "frame start cannot be UNBOUNDED FOLLOWING.",
		"SELECT SUM(id) OVER (ORDER BY id ROWS BETWEEN CURRENT ROW AND UNBOUNDED PRECEDING) FROM ew": "frame end cannot be UNBOUNDED PRECEDING.",
		"SELECT SUM(id) OVER (ORDER BY id ROWS 1 FOLLOWING) FROM ew":                                 "syntax error",
	} {
		if _, err := db.Query(ctx, q); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", q, err, want)
		}
	}
	if got := queryRowsText(t, db, ctx, "SELECT id, SUM(id) OVER (ORDER BY id ROWS BETWEEN 2 FOLLOWING AND 1 FOLLOWING) FROM ew LIMIT 1"); got != "1,<nil>" {
		t.Errorf("crossing FOLLOWING offsets: %q", got)
	}
}
