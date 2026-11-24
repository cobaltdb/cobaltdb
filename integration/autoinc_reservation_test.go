package integration

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// AUTO_INCREMENT values follow InnoDB's reservations (lock mode 2): a
// multi-row INSERT ... VALUES reserves one value per row at its first
// generated value, so a statement failing later uses up the rest, and
// INSERT/REPLACE ... SELECT reserve batches of 1, 2, 4, ... values, so
// their rows leave gaps. Expected ids from MySQL 8.4.
func TestAutoIncrementReservations(t *testing.T) {
	for _, path := range []string{":memory:", filepath.Join(t.TempDir(), "ai.db")} {
		t.Run(filepath.Base(path), func(t *testing.T) {
			db, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			ctx := context.Background()
			mustExec(t, db, ctx, "CREATE TABLE iz (id INT AUTO_INCREMENT PRIMARY KEY, a VARCHAR(3), b INT UNIQUE)")
			mustExec(t, db, ctx, "CREATE TABLE src (n INT)")
			mustExec(t, db, ctx, "INSERT INTO src VALUES (1), (2), (3), (4), (5)")
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) VALUES ('p', 1)")
			for i, q := range []string{
				"INSERT INTO iz (a, b) VALUES ('toolong', 2), ('x', 3)",               // nothing reserved
				"INSERT INTO iz (a, b) VALUES ('ok', 10), ('toolong', 11), ('x', 12)", // 3 reserved
				"INSERT INTO iz (a, b) VALUES ('u1', 25), ('u2', 1), ('u3', 26)",      // 3 reserved
			} {
				if _, err := db.Exec(ctx, q); err == nil {
					t.Fatalf("%s succeeded", q)
				}
				mustExec(t, db, ctx, fmt.Sprintf("INSERT INTO iz (a, b) VALUES ('s', %d)", 100+i))
			}
			if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM iz WHERE a = 's'"); got != "2,6,10" {
				t.Errorf("ids after failed multi-row INSERTs = %q, want 2,6,10", got)
			}
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) SELECT 'q', n + 200 FROM src WHERE n <= 2") // 11, 12; 13 reserved
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) VALUES ('t', 300)")
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) SELECT 'r', n + 400 FROM src") // 15..19; 15..21 reserved
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) VALUES ('t', 500)")
			mustExec(t, db, ctx, "REPLACE INTO iz (a, b) SELECT 'w', n + 600 FROM src WHERE n <= 2") // 23, 24; 25 reserved
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) VALUES ('t', 700)")
			if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM iz WHERE a = 't'"); got != "14,22,26" {
				t.Errorf("ids after INSERT ... SELECT = %q, want 14,22,26", got)
			}
			mustExec(t, db, ctx, "INSERT INTO iz (a, b) VALUES ('m', 800), ('n', 801)")
			if got := rowsToStr(t, db, ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM iz WHERE b >= 800"); got != "27,28" {
				t.Errorf("multi-row INSERT ids = %q, want 27,28 (no gap on success)", got)
			}
		})
	}
}
