package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// A multi-row INSERT reported its last AUTO_INCREMENT value as
// LAST_INSERT_ID; MySQL reports the first, and clients number the rows from
// it (GORM and Sequelize batch creates), so they gave rows the ids of their
// neighbours and later writes failed foreign key checks or hit other rows.
func TestMultiRowInsertReportsFirstID(t *testing.T) {
	for _, mode := range []string{"memory", "disk"} {
		t.Run(mode, func(t *testing.T) {
			path := ":memory:"
			if mode == "disk" {
				path = filepath.Join(t.TempDir(), "ids.db")
			}
			edb, err := engine.Open(path, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer edb.Close()
			srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
			if err := srv.Listen("127.0.0.1:0"); err != nil {
				t.Fatal(err)
			}
			defer srv.Close()
			db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=10s", srv.Addr()))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if _, err := db.ExecContext(ctx, "CREATE TABLE langs (id INT PRIMARY KEY AUTO_INCREMENT, code VARCHAR(8) UNIQUE)"); err != nil {
				t.Fatal(err)
			}
			check := func(q string, wantID, wantRows int64) {
				t.Helper()
				res, err := db.ExecContext(ctx, q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				id, _ := res.LastInsertId()
				n, _ := res.RowsAffected()
				var fn int64
				if err := db.QueryRowContext(ctx, "SELECT LAST_INSERT_ID()").Scan(&fn); err != nil {
					t.Fatal(err)
				}
				if id != wantID || fn != wantID || n != wantRows {
					t.Errorf("%s: LastInsertId %d, LAST_INSERT_ID() %d, rows %d; want %d, %d", q, id, fn, n, wantID, wantRows)
				}
			}
			check("INSERT INTO langs (code) VALUES ('en'), ('tr'), ('de')", 1, 3)
			check("INSERT INTO langs (code) VALUES ('fr')", 4, 1)
			// GORM's batch create: ON DUPLICATE KEY UPDATE id = id.
			check("INSERT INTO langs (code) VALUES ('es'), ('it') ON DUPLICATE KEY UPDATE id = id", 5, 2)
			// MySQL 8.4: the skipped duplicate's id 7 goes to 'pt', and the
			// statement still uses up one id per row (8), so REPLACE starts
			// at 9.
			check("INSERT IGNORE INTO langs (code) VALUES ('en'), ('pt')", 7, 1)
			check("REPLACE INTO langs (code) VALUES ('nl'), ('sv')", 9, 2)
			var ids string
			if err := db.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM langs WHERE code IN ('es', 'it', 'pt', 'nl', 'sv')").Scan(&ids); err != nil || ids != "5,6,7,9,10" {
				t.Errorf("ids: %s, %v", ids, err)
			}
		})
	}
}
