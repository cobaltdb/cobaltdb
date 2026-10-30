package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

func TestZZWriteTiming(t *testing.T) {
	db, _ := engine.Open(":memory:", nil)
	defer db.Close()
	ctx := context.Background()
	db.Exec(ctx, "CREATE TABLE o (id INT PRIMARY KEY, cid INT, total INT, st VARCHAR(10), KEY kc (cid))")
	db.Exec(ctx, "CREATE TABLE c (id INT PRIMARY KEY, name VARCHAR(20))")
	for i := 0; i < 100; i++ {
		var sb, sc strings.Builder
		for j := 0; j < 1000; j++ {
			n := i*1000 + j
			if j > 0 {
				sb.WriteString(",")
				sc.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d, %d, %d, 'new')", n, n%5000, j)
			fmt.Fprintf(&sc, "(%d, 'n%d')", n, n)
		}
		db.Exec(ctx, "INSERT INTO o VALUES "+sb.String())
		db.Exec(ctx, "INSERT INTO c VALUES "+sc.String())
	}
	for _, q := range []string{
		"UPDATE o SET total = 1 WHERE o.id = 5",
		"UPDATE o SET total = 1 WHERE `o`.`id` IN (6, 7, 8)",
		"DELETE FROM o WHERE o.id = 9",
		"UPDATE o SET st = 'x' WHERE o.cid = 42",
		"DELETE FROM o WHERE id IN (SELECT id FROM c WHERE id < 3)",
		"UPDATE o SET total = total + 1 WHERE cid IN (SELECT id FROM c WHERE name = 'n7')",
		"UPDATE o JOIN c ON c.id = o.cid SET o.st = c.name WHERE o.id = 77",
		"DELETE o FROM o JOIN c ON c.id = o.cid WHERE o.id = 78",
		"UPDATE o AS x SET total = 2 WHERE x.id = 80",
		"INSERT INTO o (id, cid, total, st) SELECT id + 200000, id, 0, 'copy' FROM c WHERE id < 5",
		"INSERT INTO o VALUES (300001, 1, 1, 'a') ON DUPLICATE KEY UPDATE total = total + 1",
		"REPLACE INTO o VALUES (300001, 1, 1, 'b')",
	} {
		start := time.Now()
		res, err := db.Exec(ctx, q)
		t.Logf("%8.1fms rows=%d err=%v %s", float64(time.Since(start).Microseconds())/1000, res.RowsAffected, err, q)
	}
}
