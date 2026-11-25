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

// The collation a client announces in the handshake is the session's
// collation_connection, as in MySQL: go-sql-driver sends
// utf8mb4_general_ci, so literals compare under it ('ß' = 's') and
// @@collation_connection reports it; a DSN collation overrides it.
func TestHandshakeCollationIsConnectionCollation(t *testing.T) {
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
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, c := range []struct{ dsn, collation, eszett, ci string }{
		{"", "utf8mb4_general_ci", "1", "1"},
		{"&collation=utf8mb4_bin", "utf8mb4_bin", "0", "0"},
		{"&collation=utf8mb4_0900_ai_ci", "utf8mb4_0900_ai_ci", "0", "1"},
	} {
		db, err := sql.Open("mysql", fmt.Sprintf("app@tcp(%s)/?timeout=3s&readTimeout=5s%s", srv.Addr(), c.dsn))
		if err != nil {
			t.Fatal(err)
		}
		db.SetMaxOpenConns(1)
		var coll, eszett, ci string
		if err := db.QueryRowContext(ctx, "SELECT @@collation_connection, 'ß' = 's', 'a' = 'A'").Scan(&coll, &eszett, &ci); err != nil {
			t.Fatal(err)
		}
		db.Close()
		if coll != c.collation || eszett != c.eszett || ci != c.ci {
			t.Fatalf("%q: got %s %s %s, want %s %s %s", c.dsn, coll, eszett, ci, c.collation, c.eszett, c.ci)
		}
	}
}
