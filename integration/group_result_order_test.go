package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestGroupResultOrder pins the order MySQL 8.4 returns groups in without
// ORDER BY: sorted by key (NULL first) for a sort-based aggregate
// (GROUP_CONCAT, JSON_ARRAYAGG, DISTINCT aggregates) or a grouping read
// through an index of the grouped columns, else in the order the groups
// first appear, also past the parallel threshold (the parallel path sorted
// the encoded keys: 1, 10, 2). Grouped joins sort for sort-based
// aggregates only. Windows inside expressions order the rows like plain
// ones.
func TestGroupResultOrder(t *testing.T) {
	db, err := engine.Open(":memory:", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx := context.Background()
	mustExec(t, db, ctx, "CREATE TABLE t (id INT PRIMARY KEY, c VARCHAR(5), d INT, e INT, KEY(d))")
	mustExec(t, db, ctx, "INSERT INTO t VALUES (1,'z',3,1),(2,'x',1,1),(3,'y',2,2),(4,'x',3,2),(5,NULL,NULL,3)")
	for q, want := range map[string]string{
		"SELECT c, GROUP_CONCAT(id) FROM t GROUP BY c":                                             "NULL|5;x|2,4;y|3;z|1",
		"SELECT c, COUNT(DISTINCT d) FROM t GROUP BY c":                                            "NULL|0;x|2;y|1;z|1",
		"SELECT c, COUNT(*) FROM t GROUP BY c":                                                     "z|1;x|2;y|1;NULL|1",
		"SELECT d, SUM(e) FROM t GROUP BY d":                                                       "NULL|3;1|1;2|2;3|3",
		"SELECT d, COUNT(*) FROM t WHERE id > 1 GROUP BY d":                                        "1|1;2|1;3|1;NULL|1",
		"SELECT d, COUNT(*) FROM t WHERE d > 0 GROUP BY d":                                         "1|1;2|1;3|2",
		"SELECT e % 2, GROUP_CONCAT(id) FROM t GROUP BY e % 2":                                     "0|3,4;1|1,2,5",
		"SELECT c, GROUP_CONCAT(id) FROM t GROUP BY c LIMIT 2":                                     "NULL|5;x|2,4",
		"SELECT id, e - AVG(e) OVER (PARTITION BY c) FROM t":                                       "5|0;2|-0.5;4|0.5;3|0;1|0",
		"SELECT t.d, SUM(t.e) FROM t GROUP BY t.d":                                                 "NULL|3;1|1;2|2;3|3",
		"SELECT x.d, COUNT(*) FROM t x GROUP BY x.d":                                               "NULL|1;1|1;2|1;3|2",
		"SELECT a.c, GROUP_CONCAT(b.id ORDER BY b.id) FROM t a JOIN t b ON b.e = a.e GROUP BY a.c": "NULL|5;x|1,2,3,4;y|3,4;z|1,2",
		"SELECT a.c, COUNT(*) FROM t a JOIN t b ON b.e = a.e GROUP BY a.c":                         "z|2;x|4;y|2;NULL|1",
		"SELECT c, GROUP_CONCAT(id) FROM t GROUP BY c ORDER BY c DESC":                             "z|1;y|3;x|2,4;NULL|5",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	// An ENUM groups in declaration order (MySQL's index and sort order).
	mustExec(t, db, ctx, "CREATE TABLE lg (id INT PRIMARY KEY, lvl ENUM('debug','info','warn','error'), msg VARCHAR(20), KEY (lvl))")
	mustExec(t, db, ctx, "INSERT INTO lg VALUES (1,'info','start'),(2,'warn','disk'),(3,'error','full'),(4,'info','retry'),(5,'debug','x'),(6,'error','oom')")
	for q, want := range map[string]string{
		"SELECT lvl, COUNT(*) FROM lg GROUP BY lvl":                                    "debug|1;info|2;warn|1;error|2",
		"SELECT lvl, GROUP_CONCAT(msg ORDER BY id SEPARATOR ' ') FROM lg GROUP BY lvl": "debug|x;info|start retry;warn|disk;error|full oom",
	} {
		if got := rowsToStr(t, db, ctx, q); got != want {
			t.Errorf("%s = %q, want %q", q, got, want)
		}
	}
	mustExec(t, db, ctx, "CREATE TABLE big (id INT PRIMARY KEY, g INT)")
	var sb strings.Builder
	sb.WriteString("INSERT INTO big VALUES ")
	for i := 0; i < 3000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d,%d)", i, []int{10, 2, 1}[i%3])
	}
	mustExec(t, db, ctx, sb.String())
	if got, want := rowsToStr(t, db, ctx, "SELECT g, COUNT(*) FROM big GROUP BY g"), "10|1000;2|1000;1|1000"; got != want {
		t.Errorf("parallel GROUP BY order = %q, want %q", got, want)
	}
}
