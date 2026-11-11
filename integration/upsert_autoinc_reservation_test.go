package integration

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// TestUpsertAutoIncrementReservation pins MySQL 8.4's AUTO_INCREMENT
// values for INSERT ... ON DUPLICATE KEY UPDATE: a VALUES row that becomes
// an update gives its value to the next row while the statement still
// reserves one value per row; INSERT ... SELECT rows consume a value each.
// Each row used to consume one, so ids skipped where MySQL's do not.
func TestUpsertAutoIncrementReservation(t *testing.T) {
	for _, path := range []string{":memory:", "disk"} {
		t.Run(path, func(t *testing.T) {
			if path == "disk" {
				path = filepath.Join(t.TempDir(), "x.db")
			}
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = db.Close() }()
			ctx := engine.WithSession(context.Background(), engine.NewSession())
			for _, s := range []string{
				"CREATE TABLE t1 (id INT AUTO_INCREMENT PRIMARY KEY, c1 CHAR(1) UNIQUE KEY, cnt INT DEFAULT 1)",
				"INSERT INTO t1 (c1) VALUES ('A'), ('B'), ('C')",
				"INSERT INTO t1 (c1) VALUES ('A'), ('X'), ('Y'), ('Z') ON DUPLICATE KEY UPDATE cnt = cnt + 1",
				"INSERT INTO t1 (c1) VALUES ('Q')",
				"INSERT INTO t1 (c1) VALUES ('A') ON DUPLICATE KEY UPDATE cnt = cnt + 1",
				"INSERT INTO t1 (c1) VALUES ('R')",
				"INSERT INTO t1 (c1) VALUES ('X'), ('S') ON DUPLICATE KEY UPDATE cnt = cnt + 1",
				"INSERT INTO t1 (c1) SELECT 'Y' UNION ALL SELECT 'T' ON DUPLICATE KEY UPDATE cnt = cnt + 1",
				"INSERT INTO t1 (id, c1) VALUES (50, 'E'), (NULL, 'F'), (NULL, 'A'), (NULL, 'G') ON DUPLICATE KEY UPDATE cnt = cnt + 1",
				"INSERT INTO t1 (c1) VALUES ('H')",
			} {
				mustExec(t, db, ctx, s)
			}
			want := "1|A|4;2|B|1;3|C|1;4|X|2;5|Y|2;6|Z|1;8|Q|1;10|R|1;11|S|1;13|T|1;50|E|1;51|F|1;52|G|1;55|H|1"
			if got := rowsToStr(t, db, ctx, "SELECT id, c1, cnt FROM t1 ORDER BY id"); got != want {
				t.Fatalf("rows:\n got %s\nwant %s", got, want)
			}
		})
	}
}
