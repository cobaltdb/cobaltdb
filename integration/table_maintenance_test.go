package integration

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// ANALYZE/OPTIMIZE/CHECK/CHECKSUM/REPAIR TABLE (run by mysqlcheck, MySQL
// Workbench and schema change tools) failed to parse. They now return
// MySQL's result sets; CHECK TABLE really compares every index with the
// rows and REPAIR TABLE rebuilds them.
func TestTableMaintenanceStatements(t *testing.T) {
	edb, err := engine.Open(filepath.Join(t.TempDir(), "maint.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := protocol.NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, s := range []string{
		"CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, w VARCHAR(64))",
		"CREATE INDEX t_v ON t (v)",
		"CREATE UNIQUE INDEX t_w ON t (w)",
		"INSERT INTO t VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 20, 'c')",
		"DELETE FROM t WHERE id = 3",
	} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(s, err)
		}
	}
	result := func(q string) string {
		t.Helper()
		rows, err := db.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		defer rows.Close()
		cols, _ := rows.Columns()
		var out []string
		for rows.Next() {
			vals := make([]sql.NullString, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				t.Fatal(err)
			}
			var cells []string
			for _, v := range vals {
				cells = append(cells, v.String)
			}
			out = append(out, strings.Join(cells, "|"))
		}
		return strings.Join(cols, ",") + ":" + strings.Join(out, ";")
	}
	for q, want := range map[string]string{
		"ANALYZE TABLE t":                    "Table,Op,Msg_type,Msg_text:shop.t|analyze|status|OK",
		"ANALYZE NO_WRITE_TO_BINLOG TABLE t": "Table,Op,Msg_type,Msg_text:shop.t|analyze|status|OK",
		"ANALYZE TABLES t":                   "Table,Op,Msg_type,Msg_text:shop.t|analyze|status|OK",
		"OPTIMIZE TABLE t":                   "Table,Op,Msg_type,Msg_text:shop.t|optimize|note|Table does not support optimize, doing recreate + analyze instead;shop.t|optimize|status|OK",
		"CHECK TABLE t, nope EXTENDED":       "Table,Op,Msg_type,Msg_text:shop.t|check|status|OK;shop.nope|check|Error|Table 'shop.nope' doesn't exist;shop.nope|check|status|Operation failed",
		"REPAIR TABLE t":                     "Table,Op,Msg_type,Msg_text:shop.t|repair|note|The storage engine for the table doesn't support repair",
	} {
		if got := result(q); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
	sum := result("CHECKSUM TABLE t")
	if !strings.HasPrefix(sum, "Table,Checksum:shop.t|") || strings.HasSuffix(sum, "|") {
		t.Errorf("CHECKSUM TABLE t: %s", sum)
	}
	if _, err := db.ExecContext(ctx, "UPDATE t SET v = 11 WHERE id = 1"); err != nil {
		t.Fatal(err)
	}
	if again := result("CHECKSUM TABLE t"); again == sum {
		t.Errorf("CHECKSUM TABLE did not change after an update: %s", again)
	}
	// Exec works too (the rows are dropped).
	if _, err := db.ExecContext(ctx, "ANALYZE TABLE t"); err != nil {
		t.Errorf("Exec ANALYZE TABLE: %v", err)
	}
	// The data and indexes are intact.
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM t WHERE v = 20").Scan(&n); err != nil || n != 1 {
		t.Errorf("after maintenance: %d, %v", n, err)
	}
}
