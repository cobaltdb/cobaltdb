package protocol

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/cobaltdb/cobaltdb/pkg/engine"
)

// information_schema.PROCESSLIST did not exist (Friendica reads its own
// running queries from it: "Table 'friendica.information_schema.
// processlist' doesn't exist"). It lists the connections the session may
// see, like SHOW PROCESSLIST, with the running statement and database.
func TestInformationSchemaProcesslist(t *testing.T) {
	edb, err := engine.Open(":memory:", engine.DefaultOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer edb.Close()
	srv := NewMySQLServer(edb, "8.0.36-CobaltDB")
	if err := srv.Listen("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/shop?timeout=3s&readTimeout=10s", srv.Addr()))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	other, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := other.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rows, err := conn.QueryContext(ctx, "SELECT ID, DB, COMMAND, INFO FROM information_schema.PROCESSLIST ORDER BY ID")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var id int64
		var dbName, command, info sql.NullString
		if err := rows.Scan(&id, &dbName, &command, &info); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, dbName.String+"|"+command.String+"|"+info.String)
	}
	got := strings.Join(lines, "\n")
	if len(lines) != 2 || !strings.Contains(got, "shop|Sleep|") ||
		!strings.Contains(got, "shop|Query|SELECT ID, DB, COMMAND, INFO FROM information_schema.PROCESSLIST ORDER BY ID") {
		t.Errorf("PROCESSLIST:\n%s", got)
	}
}
