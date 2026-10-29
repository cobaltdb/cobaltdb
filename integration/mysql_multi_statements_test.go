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

// The handshake advertised CLIENT_MULTI_STATEMENTS, but a COM_QUERY with
// several ';'-separated statements failed with a parse error. Each
// statement now sends its own result (all but the last flagged
// SERVER_MORE_RESULTS_EXISTS) and the first error ends the query.
func TestMySQLMultiStatements(t *testing.T) {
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
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s&multiStatements=true", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if _, err := db.ExecContext(ctx, `CREATE TABLE m (id INT PRIMARY KEY, note TEXT);
		INSERT INTO m VALUES (1, 'a;b'), (2, 'it''s; fine');
		INSERT INTO m VALUES (3, "x\";y") -- trailing; comment
		; UPDATE m SET note = CONCAT(note, '!') WHERE id = 1;`); err != nil {
		t.Fatalf("script: %v", err)
	}

	rows, err := db.QueryContext(ctx, "SELECT note FROM m WHERE id = 1; SELECT COUNT(*) FROM m; SELECT id FROM m ORDER BY id DESC LIMIT 1")
	if err != nil {
		t.Fatal(err)
	}
	var results []string
	for {
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				t.Fatal(err)
			}
			results = append(results, v)
		}
		if !rows.NextResultSet() {
			break
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	rows.Close()
	if got := strings.Join(results, "|"); got != "a;b!|3|3" {
		t.Fatalf("results %q, want a;b!|3|3", got)
	}

	// The first error stops the script; later statements do not run.
	_, err = db.ExecContext(ctx, "INSERT INTO m VALUES (4, 'ok'); INSERT INTO m VALUES (1, 'dup'); INSERT INTO m VALUES (5, 'never')")
	if err == nil || !strings.Contains(err.Error(), "1062") {
		t.Fatalf("script with a duplicate key: %v, want error 1062", err)
	}
	var ids string
	if err := db.QueryRowContext(ctx, "SELECT GROUP_CONCAT(id ORDER BY id) FROM m").Scan(&ids); err != nil {
		t.Fatal(err)
	}
	if ids != "1,2,3,4" {
		t.Fatalf("ids after the failed script: %s, want 1,2,3,4", ids)
	}

	// A single statement with a trailing semicolon is still one statement.
	var one int
	if err := db.QueryRowContext(ctx, "SELECT 1;").Scan(&one); err != nil || one != 1 {
		t.Fatalf("SELECT 1; = %d, %v", one, err)
	}
}
