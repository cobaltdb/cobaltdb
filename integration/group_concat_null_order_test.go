package integration

import (
	"context"
	"testing"
)

// TestGroupConcatOrderByMySQLTree pins MySQL 8.4's GROUP_CONCAT ORDER BY,
// which sorts in a tree over temporary-table fields: a NULL key compares
// as its type's zero value (0, the empty string, the zero date or time),
// rows with equal keys come out in reverse row order, and with DISTINCT
// each value keeps its first row (and that row's keys).
func TestGroupConcatOrderByMySQLTree(t *testing.T) {
	db, _ := p2db(t)
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE gn (id INT PRIMARY KEY, i INT, f DOUBLE, s VARCHAR(5) COLLATE utf8mb4_0900_ai_ci, d DATETIME, t TIME, dc DECIMAL(5,2), g INT)")
	mustExec(t, db, ctx, "INSERT INTO gn VALUES (1,NULL,NULL,NULL,NULL,NULL,NULL,1),(2,-5,-1.5,'','2020-01-01 00:00:00','-01:00:00',-1,2),(3,0,0,'a','1990-05-05 10:00:00','00:00:00',0,1),(4,5,2.5,' ',NULL,'10:00:00',1,2),(5,NULL,NULL,NULL,NULL,NULL,NULL,1),(6,0,-0.0,'0','1999-01-01 00:00:00',NULL,0,2)")
	mustExec(t, db, ctx, "CREATE TABLE gd (id INT PRIMARY KEY, x VARCHAR(3) COLLATE utf8mb4_0900_ai_ci, y INT)")
	mustExec(t, db, ctx, "INSERT INTO gd VALUES (1,'a',3),(2,'b',2),(3,'a',1),(4,'c',NULL),(5,'b',5),(6,'A',0)")
	cases := []struct{ q, want string }{
		{"SELECT GROUP_CONCAT(id ORDER BY i, id), GROUP_CONCAT(id ORDER BY i DESC, id) FROM gn", "2,1,3,5,6,4|4,1,3,5,6,2"},
		{"SELECT GROUP_CONCAT(id ORDER BY f, id), GROUP_CONCAT(id ORDER BY dc, id) FROM gn", "2,1,3,5,6,4|2,1,3,5,6,4"},
		{"SELECT GROUP_CONCAT(id ORDER BY s, id), GROUP_CONCAT(id ORDER BY s DESC, id) FROM gn", "1,2,5,4,6,3|3,6,4,1,2,5"},
		{"SELECT GROUP_CONCAT(id ORDER BY d, id), GROUP_CONCAT(id ORDER BY d DESC, id) FROM gn", "1,4,5,3,6,2|2,6,3,1,4,5"},
		{"SELECT GROUP_CONCAT(id ORDER BY t, id), GROUP_CONCAT(id ORDER BY t DESC, id) FROM gn", "2,1,3,5,6,4|4,1,3,5,6,2"},
		{"SELECT GROUP_CONCAT(id ORDER BY i + 1, id), GROUP_CONCAT(id ORDER BY i * 1.5, id) FROM gn", "2,1,5,3,6,4|2,1,3,5,6,4"},
		{"SELECT GROUP_CONCAT(id ORDER BY i), GROUP_CONCAT(id ORDER BY i DESC), GROUP_CONCAT(id ORDER BY g) FROM gn", "2,6,5,3,1,4|4,6,5,3,1,2|5,3,1,6,4,2"},
		{"SELECT g, GROUP_CONCAT(id ORDER BY i) FROM gn GROUP BY g ORDER BY g", "1|5,3,1;2|2,6,4"},
		{"SELECT GROUP_CONCAT(s ORDER BY g SEPARATOR '/'), GROUP_CONCAT(DISTINCT g ORDER BY i) FROM gn", "a/0/ /|2,1"},
		{"SELECT GROUP_CONCAT(DISTINCT x ORDER BY y), GROUP_CONCAT(DISTINCT x ORDER BY y DESC), GROUP_CONCAT(DISTINCT x ORDER BY x DESC), GROUP_CONCAT(DISTINCT x, y ORDER BY y) FROM gd", "c,b,a|a,b,c|c,b,a|A0,a1,b2,a3,b5"},
		{"SELECT GROUP_CONCAT(DISTINCT x ORDER BY y) FROM (SELECT * FROM gd ORDER BY id DESC LIMIT 10) t", "c,A,b"},
		{"SELECT GROUP_CONCAT(DISTINCT x ORDER BY id DESC) FROM gd", "c,b,a"},
	}
	for _, c := range cases {
		if got := rowsToStr(t, db, ctx, c.q); got != c.want {
			t.Errorf("%s = %s, want %s", c.q, got, c.want)
		}
	}
}
