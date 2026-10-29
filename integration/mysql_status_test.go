package integration

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// SHOW [GLOBAL] STATUS returned no rows, so monitoring (mysqld_exporter,
// mysqladmin status) saw nothing; COM_STATISTICS reported the connection's
// age as Uptime and 0 queries. The engine now counts statements (Questions,
// Com_*) and the MySQL server adds its connection counters.
func TestMySQLStatusVariables(t *testing.T) {
	edb, err := engine.Open(":memory:", nil)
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

	status := func(name string) int64 {
		t.Helper()
		var n string
		var v int64
		if err := db.QueryRowContext(ctx, "SHOW GLOBAL STATUS LIKE '"+name+"'").Scan(&n, &v); err != nil {
			t.Fatalf("SHOW GLOBAL STATUS LIKE '%s': %v", name, err)
		}
		return v
	}
	questions, selects, inserts := status("Questions"), status("Com_select"), status("Com_insert")
	for _, s := range []string{"CREATE TABLE t (id INT PRIMARY KEY)", "INSERT INTO t VALUES (1)", "INSERT INTO t VALUES (2)"} {
		if _, err := db.ExecContext(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM t").Scan(&n); err != nil {
		t.Fatal(err)
	}
	// Each SHOW STATUS is a statement too.
	if got := status("Questions"); got != questions+3+4 {
		t.Errorf("Questions went from %d to %d, want +7", questions, got)
	}
	if got := status("Com_insert"); got != inserts+2 {
		t.Errorf("Com_insert went from %d to %d, want +2", inserts, got)
	}
	if got := status("Com_select"); got != selects+1 {
		t.Errorf("Com_select went from %d to %d, want +1", selects, got)
	}
	if got := status("Threads_connected"); got != 1 {
		t.Errorf("Threads_connected = %d, want 1", got)
	}
	if got := status("Threads_running"); got != 1 { // the SHOW STATUS itself
		t.Errorf("Threads_running = %d, want 1", got)
	}
	if got := status("Connections"); got < 1 {
		t.Errorf("Connections = %d", got)
	}
	var rows int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.GLOBAL_STATUS WHERE VARIABLE_NAME IN ('Uptime', 'Questions', 'Slow_queries', 'Max_used_connections', 'Aborted_connects')").Scan(&rows); err != nil || rows != 5 {
		t.Errorf("information_schema.GLOBAL_STATUS: %d rows, %v", rows, err)
	}
	// A closed server's counters leave the totals.
	srv.Close()
	if v := edb.StatusVariables()["Threads_connected"]; v != 0 {
		t.Errorf("Threads_connected after Close = %d", v)
	}
}
