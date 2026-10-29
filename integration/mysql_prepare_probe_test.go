package integration

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
	"github.com/cobaltdb/cobaltdb/pkg/protocol"
	_ "github.com/go-sql-driver/mysql"
)

// COM_STMT_PREPARE learned a statement's columns by running it with NULL
// parameters. So LIMIT ? failed at prepare ("LIMIT must be a non-negative
// integer": every server-side prepared paginated query failed, as
// go-sql-driver, mysql2's execute and Connector/J's server prepared
// statements send them), WHERE id = ? scanned the whole table on every
// prepare (go-sql-driver prepares each query with arguments), and
// preparing SELECT GET_LOCK(...) took the lock. The probe now runs SELECTs
// with LIMIT 0, which reads nothing, and without side effects.
func TestMySQLPrepareProbe(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=30s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	if _, err := db.ExecContext(ctx, "CREATE TABLE big (id INTEGER PRIMARY KEY, v INTEGER)"); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100000; i += 2000 {
		var sb strings.Builder
		sb.WriteString("INSERT INTO big VALUES ")
		for j := i; j < i+2000; j++ {
			if j > i {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, "(%d,%d)", j, j%100)
		}
		if _, err := db.ExecContext(ctx, sb.String()); err != nil {
			t.Fatal(err)
		}
	}

	// Pagination with placeholders.
	rows, err := db.QueryContext(ctx, "SELECT id FROM big WHERE v = ? ORDER BY id LIMIT ? OFFSET ?", 7, 3, 2)
	if err != nil {
		t.Fatalf("prepared LIMIT ? OFFSET ?: %v", err)
	}
	var ids []string
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, fmt.Sprint(id))
	}
	rows.Close()
	if strings.Join(ids, ",") != "207,307,407" {
		t.Fatalf("page = %v, want 207,307,407", ids)
	}

	// Prepared point queries cost far less than a table scan each.
	start := time.Now()
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM big WHERE v = -1").Scan(&n); err != nil {
		t.Fatal(err)
	}
	scan := time.Since(start)
	start = time.Now()
	for i := 0; i < 50; i++ {
		var v int
		if err := db.QueryRowContext(ctx, "SELECT v FROM big WHERE id = ?", i*997).Scan(&v); err != nil || v != (i*997)%100 {
			t.Fatalf("point query %d: %d, %v", i, v, err)
		}
	}
	if points := time.Since(start); points > 10*scan+200*time.Millisecond {
		t.Errorf("50 prepared point queries took %v, one table scan %v: the prepare scans the table", points, scan)
	}

	// Preparing a GET_LOCK call does not take the lock.
	stmt, err := db.PrepareContext(ctx, "SELECT GET_LOCK('probe', 0)")
	if err != nil {
		t.Fatal(err)
	}
	var got int
	if err := stmt.QueryRowContext(ctx).Scan(&got); err != nil || got != 1 {
		t.Fatalf("GET_LOCK: %d, %v", got, err)
	}
	stmt.Close()
	if err := db.QueryRowContext(ctx, "SELECT RELEASE_LOCK('probe')").Scan(&got); err != nil || got != 1 {
		t.Fatalf("RELEASE_LOCK: %d, %v", got, err)
	}
	if err := db.QueryRowContext(ctx, "SELECT IS_FREE_LOCK('probe')").Scan(&got); err != nil || got != 1 {
		t.Fatalf("after one RELEASE_LOCK the lock is still held (the prepare took it too): %d, %v", got, err)
	}
}
