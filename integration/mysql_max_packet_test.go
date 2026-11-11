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

// The MySQL server accepted statements of at most 10,000 bytes (while
// reporting @@max_allowed_packet = 64 MiB) and dropped the connection on a
// larger one without an error, so any sizeable bulk INSERT or mysqldump
// import failed with "invalid connection"; the parser also stopped at 1 MiB,
// 65,536 tokens and 4,096-item lists. Result values were limited to 1 MiB.
// Statements now go up to max_allowed_packet (64 MiB by default,
// SetMaxAllowedPacket), a larger one gets error 1153, and result rows up to
// one protocol packet (16 MiB) are returned.
func TestMySQLMaxAllowedPacket(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=60s&maxAllowedPacket=0", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	var reported int64
	if err := db.QueryRowContext(ctx, "SELECT @@max_allowed_packet").Scan(&reported); err != nil || reported != 64<<20 {
		t.Fatalf("@@max_allowed_packet = %d, %v; want %d", reported, err, 64<<20)
	}
	if _, err := db.ExecContext(ctx, "CREATE TABLE docs (id INTEGER PRIMARY KEY, body LONGTEXT)"); err != nil {
		t.Fatal(err)
	}

	// A 2 MB multi-row INSERT, as mysqldump writes them.
	var sb strings.Builder
	sb.WriteString("INSERT INTO docs VALUES ")
	for i := 0; i < 2000; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, "(%d,'%s')", i, strings.Repeat("x", 1000))
	}
	if _, err := db.ExecContext(ctx, sb.String()); err != nil {
		t.Fatalf("%d-byte INSERT: %v", sb.Len(), err)
	}
	var n int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM docs").Scan(&n); err != nil || n != 2000 {
		t.Fatalf("COUNT(*) = %d, %v", n, err)
	}

	// ORMs send IN lists of many thousands of ids (the parser stopped at
	// 4,096 items).
	ids := make([]string, 10000)
	for i := range ids {
		ids[i] = fmt.Sprint(i)
	}
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM docs WHERE id IN ("+strings.Join(ids, ",")+")").Scan(&n); err != nil || n != 2000 {
		t.Fatalf("10,000-item IN list: %d, %v", n, err)
	}

	// A 5 MB value through a prepared statement and back, both protocols.
	big := strings.Repeat("abcdefghij", 500000)
	if _, err := db.ExecContext(ctx, "INSERT INTO docs VALUES (?, ?)", 9999, big); err != nil {
		t.Fatalf("prepared 5 MB insert: %v", err)
	}
	var got string
	if err := db.QueryRowContext(ctx, "SELECT body FROM docs WHERE id = 9999").Scan(&got); err != nil || got != big {
		t.Fatalf("text protocol read of 5 MB value: %d bytes, %v", len(got), err)
	}
	if err := db.QueryRowContext(ctx, "SELECT body FROM docs WHERE id = ?", 9999).Scan(&got); err != nil || got != big {
		t.Fatalf("binary protocol read of 5 MB value: %d bytes, %v", len(got), err)
	}

	// Past the limit: error 1153, not a silently dropped connection.
	if err := srv.SetMaxAllowedPacket(1 << 20); err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, sb.String())
	if err == nil || !strings.Contains(err.Error(), "1153") {
		t.Fatalf("statement over max_allowed_packet: %v, want error 1153", err)
	}
}
